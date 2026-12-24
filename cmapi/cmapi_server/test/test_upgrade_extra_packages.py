"""Tests for optional MariaDB packages handling in install_es upgrade."""
import io
import json
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import typer
from rich.console import Console

from cmapi_server.exceptions import CMAPIBasicError
from cmapi_server.managers.upgrade import packages, repo
from cmapi_server.managers.upgrade.packages import PackagesManager
from cmapi_server.managers.upgrade.repo import MariaDBESRepoManager
from mcs_cluster_tool import tools_commands


DEB_VER = '1:10.6.22.18+maria~ubu2204'
RPM_VER = '10.6.22_18'


def fake_exec(installed: dict, available: dict):
    """Build an exec_command fake.

    :param installed: package name -> True if installed
    :param available: package name -> list of repo versions
    """
    def _exec(cmd, *args, **kwargs):
        name = cmd.split()[-1]
        if cmd.startswith('dpkg-query'):
            if name in installed:
                return True, 'ii ' if installed[name] else 'rc '
            return False, f'dpkg-query: no packages found matching {name}'
        if cmd.startswith('rpm -q'):
            return (True, name) if installed.get(name) else (False, '')
        if cmd.startswith('apt-cache madison'):
            out = ''.join(
                f' {name} | {ver} | https://dlm.mariadb.com/repo x Packages\n'
                for ver in available.get(name, [])
            )
            return True, out
        if cmd.startswith('yum info'):
            vers = available.get(name, [])
            if not vers:
                return False, 'Error: No matching Packages to list'
            return True, ''.join(
                f'Name : {name}\nVersion : {ver}\n\n' for ver in vers
            )
        # install / remove / autoremove
        return True, ''
    return _exec


def use_tmp_pending_file(test_case: unittest.TestCase) -> str:
    """Point the pending extras file to a temp dir for one test."""
    tmp_dir = tempfile.TemporaryDirectory()
    test_case.addCleanup(tmp_dir.cleanup)
    path = os.path.join(tmp_dir.name, 'pending.json')
    patcher = patch.object(packages, 'UPGRADE_PENDING_EXTRAS_PATH', path)
    test_case.addCleanup(patcher.stop)
    patcher.start()
    return path


class TestExtraPackagesDeb(unittest.TestCase):

    def setUp(self):
        self.pending_path = use_tmp_pending_file(self)
        patcher = patch.object(packages.BaseDispatcher, 'exec_command')
        self.addCleanup(patcher.stop)
        self.exec_command = patcher.start()
        self.mgr = PackagesManager('ubuntu', DEB_VER, '23.10.5')

    def _cmds(self):
        return [c.args[0] for c in self.exec_command.call_args_list]

    def test_detects_only_installed(self):
        self.exec_command.side_effect = fake_exec(
            installed={'mariadb-backup': True, 'mariadb-plugin-s3': False},
            available={},
        )
        self.assertEqual(
            self.mgr.get_installed_extra_packages(), ['mariadb-backup']
        )

    def test_check_extra_packages_reports_unavailable(self):
        self.exec_command.side_effect = fake_exec(
            installed={'mariadb-backup': True, 'mariadb-test': True},
            available={'mariadb-backup': [DEB_VER, '1:10.6.21.17+maria~ubu2204']},
        )
        self.assertEqual(
            self.mgr.check_extra_packages(),
            {
                'installed': ['mariadb-backup', 'mariadb-test'],
                'unavailable': ['mariadb-test'],
            },
        )

    def test_latest_resolves_to_server_version(self):
        mgr = PackagesManager('ubuntu', 'latest', 'latest')
        self.exec_command.side_effect = fake_exec(
            installed={'mariadb-backup': True},
            available={
                'mariadb-server': [DEB_VER, '1:10.6.21.17+maria~ubu2204'],
                'mariadb-backup': ['1:10.6.21.17+maria~ubu2204'],
            },
        )
        self.assertEqual(
            mgr.check_extra_packages()['unavailable'], ['mariadb-backup']
        )

    def test_upgrade_reinstalls_extras_last(self):
        self.exec_command.side_effect = fake_exec(
            installed={
                'mariadb-backup': True, 'mariadb-plugin-s3': True,
            },
            available={
                'mariadb-backup': [DEB_VER], 'mariadb-plugin-s3': [DEB_VER],
            },
        )
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            result = self.mgr.upgrade_mdb_and_mcs()
        self.assertEqual(
            result,
            {
                'extra_packages': ['mariadb-backup', 'mariadb-plugin-s3'],
                'skipped_extra_packages': [],
                'failed_extra_packages': [],
            },
        )
        installs = [c for c in self._cmds() if 'apt-get install' in c]
        real = [c for c in installs if ' -s ' not in c]
        self.assertEqual(len(real), 3)
        self.assertIn('mariadb-server=', real[0])
        self.assertIn('mariadb-plugin-columnstore=', real[1])
        self.assertIn(f'mariadb-backup={DEB_VER}', real[2])
        self.assertIn(f'mariadb-plugin-s3={DEB_VER}', real[2])
        self.assertIn('--allow-downgrades', real[2])
        self.assertFalse(os.path.exists(self.pending_path))

    def test_upgrade_fails_before_removal_if_unavailable(self):
        self.exec_command.side_effect = fake_exec(
            installed={'mariadb-test': True}, available={},
        )
        with self.assertRaises(CMAPIBasicError) as ctx:
            self.mgr.upgrade_mdb_and_mcs()
        self.assertIn('mariadb-test', ctx.exception.message)
        self.assertFalse(
            [c for c in self._cmds() if 'remove' in c or 'install' in c]
        )

    def test_upgrade_skips_unavailable_when_ignored(self):
        self.exec_command.side_effect = fake_exec(
            installed={'mariadb-test': True, 'mariadb-backup': True},
            available={'mariadb-backup': [DEB_VER]},
        )
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            result = self.mgr.upgrade_mdb_and_mcs(
                ignore_unavailable_extras=True
            )
        self.assertEqual(result['extra_packages'], ['mariadb-backup'])
        self.assertEqual(result['skipped_extra_packages'], ['mariadb-test'])
        self.assertFalse(
            [c for c in self._cmds() if 'install' in c and 'mariadb-test' in c]
        )
        # still installed after the server removal, so removed explicitly
        self.assertIn(
            'apt-get remove -y mariadb-test',
            [' '.join(c.split()) for c in self._cmds()],
        )

    def _fail_on(self, base, *fragments):
        """Make real (not simulated) commands with all fragments fail."""
        def _exec(cmd, *args, **kwargs):
            if ' -s ' not in cmd and all(f in cmd for f in fragments):
                return False, 'boom'
            return base(cmd, *args, **kwargs)
        return _exec

    def test_retry_after_failure_remembers_removed_extras(self):
        available = {'mariadb-backup': [DEB_VER], 'mariadb-plugin-s3': [DEB_VER]}
        self.exec_command.side_effect = self._fail_on(
            fake_exec(
                {'mariadb-backup': True, 'mariadb-plugin-s3': True}, available
            ),
            'install', 'mariadb-server=',
        )
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            with self.assertRaises(CMAPIBasicError):
                self.mgr.upgrade_mdb_and_mcs()
            # s3 was removed together with the server
            self.exec_command.side_effect = fake_exec(
                {'mariadb-backup': True}, available
            )
            self.assertEqual(
                self.mgr.check_extra_packages()['installed'],
                ['mariadb-backup', 'mariadb-plugin-s3'],
            )
            result = self.mgr.upgrade_mdb_and_mcs()
        self.assertEqual(
            result['extra_packages'], ['mariadb-backup', 'mariadb-plugin-s3']
        )
        self.assertFalse(os.path.exists(self.pending_path))

    def test_failed_extra_does_not_fail_upgrade(self):
        self.exec_command.side_effect = self._fail_on(
            fake_exec(
                {'mariadb-backup': True, 'mariadb-plugin-s3': True},
                {'mariadb-backup': [DEB_VER], 'mariadb-plugin-s3': [DEB_VER]},
            ),
            'install', 'mariadb-plugin-s3=',
        )
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            result = self.mgr.upgrade_mdb_and_mcs()
        self.assertEqual(result['extra_packages'], ['mariadb-backup'])
        self.assertEqual(result['failed_extra_packages'], ['mariadb-plugin-s3'])

    def test_nothing_removed_if_list_cannot_be_saved(self):
        self.exec_command.side_effect = fake_exec(
            {'mariadb-backup': True}, {'mariadb-backup': [DEB_VER]}
        )
        with patch.object(packages.os, 'replace', side_effect=OSError('full')):
            with self.assertRaises(CMAPIBasicError):
                self.mgr.upgrade_mdb_and_mcs()
        self.assertFalse([c for c in self._cmds() if 'remove' in c])

    def test_pending_file_content_is_not_trusted(self):
        self.exec_command.side_effect = fake_exec({}, {})
        for content, expected in (
            ('{broken', []),
            ('{"a": 1}', []),
            (json.dumps(['evil; rm', 'mariadb-backup']), ['mariadb-backup']),
        ):
            with self.subTest(content=content):
                with open(self.pending_path, 'w', encoding='utf-8') as file:
                    file.write(content)
                self.assertEqual(
                    self.mgr.get_installed_extra_packages(), expected
                )

    def test_no_extras_keeps_old_flow(self):
        self.exec_command.side_effect = fake_exec(installed={}, available={})
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            result = self.mgr.upgrade_mdb_and_mcs()
        self.assertEqual(result['extra_packages'], [])
        real = [
            c for c in self._cmds()
            if 'apt-get install' in c and ' -s ' not in c
        ]
        self.assertEqual(len(real), 2)


class TestExtraPackagesRpm(unittest.TestCase):

    def setUp(self):
        self.pending_path = use_tmp_pending_file(self)
        patcher = patch.object(packages.BaseDispatcher, 'exec_command')
        self.addCleanup(patcher.stop)
        self.exec_command = patcher.start()
        self.mgr = PackagesManager('rocky', RPM_VER, '23.10.5')

    def test_upgrade_reinstalls_extras_rpm(self):
        self.exec_command.side_effect = fake_exec(
            installed={'MariaDB-backup': True, 'MariaDB-test': True},
            available={
                'MariaDB-backup': [RPM_VER], 'MariaDB-test': [RPM_VER],
            },
        )
        with patch.object(PackagesManager, '_backup_columnstore_cnf'):
            result = self.mgr.upgrade_mdb_and_mcs()
        self.assertEqual(
            result['extra_packages'], ['MariaDB-backup', 'MariaDB-test']
        )
        cmds = [
            ' '.join(c.args[0].split())
            for c in self.exec_command.call_args_list
        ]
        self.assertIn(
            f'yum install -y MariaDB-backup-{RPM_VER} MariaDB-test-{RPM_VER}',
            cmds,
        )

    def test_unavailable_rpm(self):
        self.exec_command.side_effect = fake_exec(
            installed={'MariaDB-s3-engine': True}, available={},
        )
        self.assertEqual(
            self.mgr.check_extra_packages()['unavailable'],
            ['MariaDB-s3-engine'],
        )


class TestUnsupportedRepo(unittest.TestCase):

    def _mgr(self, os_type='ubuntu', os_version='jammy'):
        return MariaDBESRepoManager(
            token='t', arch='x86_64', os_type=os_type,
            os_version=os_version, mariadb_version='10.6.22-18',
        )

    @patch.object(repo, 'get_installed_or_pending_packages', return_value=[])
    @patch.object(repo.requests, 'get')
    def test_not_needed_without_test_packages(self, get, _):
        self.assertFalse(self._mgr()._need_unsupported_repo())
        get.assert_not_called()

    @patch.object(repo, 'get_installed_or_pending_packages', return_value=['mariadb-test'])
    @patch.object(repo.requests, 'get')
    def test_needed_when_repo_exists(self, get, _):
        get.return_value = MagicMock(ok=True, status_code=200)
        self.assertTrue(self._mgr()._need_unsupported_repo())
        self.assertIn(
            'mariadb-enterprise-unsupported/10.6.22-18/deb/dists/jammy',
            get.call_args.args[0],
        )

    @patch.object(repo, 'get_installed_or_pending_packages', return_value=['MariaDB-test'])
    @patch.object(repo.requests, 'get')
    def test_skipped_when_repo_missing(self, get, _):
        get.return_value = MagicMock(ok=False, status_code=404)
        self.assertFalse(
            self._mgr('rocky', '9.4')._need_unsupported_repo()
        )
        self.assertIn('/rpm/rhel/9/x86_64/', get.call_args.args[0])


class TestInstallEsExtrasFlow(unittest.TestCase):
    """Tests for the optional packages steps of the install_es command."""

    def _run(self, node_results: dict, **kwargs):
        """Run install_es with everything outside of it mocked.

        :return: tuple (exit code, ordered list of called steps)
        """
        calls = []

        def _node_step(nodes, method_name, **_):
            calls.append(method_name)
            return {n: node_results.get(method_name, {}) for n in nodes}, {}

        cluster = MagicMock()
        cluster.shutdown_cluster.side_effect = (
            lambda *_: calls.append('shutdown_cluster')
        )
        node = MagicMock()
        node.repo_pkg_versions.return_value = {
            'server_version': DEB_VER, 'columnstore_version': '23.10.6',
            'cmapi_version': '23.10.6',
        }
        mocks = {
            'setup_install_es_logging': MagicMock(),
            'get_active_nodes': MagicMock(return_value=['n1', 'n2']),
            'NodeControllerClient': MagicMock(return_value=node),
            'ClusterControllerClient': MagicMock(return_value=cluster),
            'TransactionManager': MagicMock(),
            'get_config_parser': MagicMock(),
            'get_current_key': MagicMock(),
            'wait_for_upgrade_agents_ready': MagicMock(return_value={}),
            'wait_for_cmapi_ready': MagicMock(return_value=({}, True)),
            'run_node_step_on_cluster': _node_step,
            'run_prechecks': MagicMock(return_value={
                'target_version': '10.6.22-18',
                'versions': {
                    'server_version': '10.6.21-17',
                    'columnstore_version': '23.10.5',
                    'cmapi_version': '23.10.5',
                },
            }),
        }
        with patch.multiple(tools_commands, **mocks), \
                patch.object(tools_commands.typer, 'confirm', return_value=True), \
                patch.object(tools_commands.time, 'sleep'), \
                patch.object(tools_commands, 'Console') as console_cls:
            console_cls.return_value = Console(file=io.StringIO(), width=300)
            self.console = console_cls.return_value
            with self.assertRaises(typer.Exit) as ctx:
                tools_commands.install_es(
                    token='t', target_version='10.6.22-18', **kwargs
                )
        return ctx.exception.exit_code, calls

    def test_unavailable_extras_do_not_stop_cluster(self):
        code, calls = self._run({
            'check_extra_packages': {
                'installed': ['mariadb-test'], 'unavailable': ['mariadb-test'],
            },
        })
        self.assertEqual(code, 1)
        self.assertEqual(calls, ['install_repo', 'check_extra_packages'])
        self.assertIn(
            'Nothing was upgraded or stopped yet', self.console.file.getvalue()
        )

    def test_failed_extras_are_reported(self):
        _, calls = self._run({
            'upgrade_mdb_mcs': {'failed_extra_packages': ['mariadb-backup']},
        })
        self.assertEqual(
            calls,
            ['install_repo', 'check_extra_packages', 'shutdown_cluster',
             'preupgrade_backup', 'upgrade_mdb_mcs'],
        )
        output = self.console.file.getvalue()
        self.assertIn('failed to reinstall', output)
        self.assertIn('n1: mariadb-backup', output)


if __name__ == '__main__':
    unittest.main()
