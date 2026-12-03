import subprocess
import unittest
from unittest.mock import patch

import typer
from rich.console import Console

from cmapi_server import helpers
from cmapi_server.exceptions import CEJError, CMAPIBasicError
from cmapi_server.managers.upgrade import preinstall
from cmapi_server.managers.upgrade.preinstall import PreInstallManager
from mcs_cluster_tool import install_es_helpers as h


CEJ_INFO = ('127.0.0.1', '3306', 'cej', 's3cr3t pass')


class TestCheckInstalledPlugins(unittest.TestCase):
    """Tests for PreInstallManager.check_installed_plugins."""

    def setUp(self):
        patcher = patch.object(preinstall, 'run_cej_query')
        self.addCleanup(patcher.stop)
        self.run_cej_query = patcher.start()

    def test_no_unsupported_plugins(self):
        self.run_cej_query.return_value = (
            True,
            'InnoDB\tSTORAGE ENGINE\nColumnstore\tSTORAGE ENGINE\n'
            'Mroonga_stats\tINFORMATION SCHEMA\n',
        )
        PreInstallManager.check_installed_plugins()

    def test_unsupported_plugins_reported(self):
        self.run_cej_query.return_value = (
            True,
            'InnoDB\tSTORAGE ENGINE\nSPIDER\tSTORAGE ENGINE\n'
            'Mroonga\tSTORAGE ENGINE\n',
        )
        with self.assertRaises(CMAPIBasicError) as ctx:
            PreInstallManager.check_installed_plugins()
        msg = ctx.exception.message
        self.assertIn('SPIDER (STORAGE ENGINE)', msg)
        self.assertIn('mariadb-plugin-spider', msg)
        self.assertIn("'ha_mroonga.so'", msg)
        self.assertNotIn('InnoDB', msg)

    def test_query_failure_raises(self):
        self.run_cej_query.return_value = (False, 'ERROR 1698 (28000)')
        with self.assertRaises(CMAPIBasicError) as ctx:
            PreInstallManager.check_installed_plugins()
        self.assertIn('1698', ctx.exception.message)

    def test_cej_error_raises(self):
        self.run_cej_query.side_effect = CEJError('no user')
        with self.assertRaises(CMAPIBasicError):
            PreInstallManager.check_installed_plugins()


class TestCejQueryHelpers(unittest.TestCase):
    """Tests for helpers.run_cej_query and helpers.check_cej_connection."""

    def setUp(self):
        patcher_nc = patch.object(helpers, 'NodeConfig')
        patcher_cej = patch.object(
            helpers, 'get_cej_info', return_value=CEJ_INFO
        )
        patcher_run = patch.object(helpers.subprocess, 'run')
        for p in (patcher_nc, patcher_cej, patcher_run):
            self.addCleanup(p.stop)
        patcher_nc.start()
        self.get_cej_info = patcher_cej.start()
        self.run = patcher_run.start()
        self.run.return_value = subprocess.CompletedProcess([], 0, stdout='1\n')

    def test_run_cej_query_command(self):
        success, output = helpers.run_cej_query('SELECT 1;')
        self.assertTrue(success)
        self.assertEqual(output, '1\n')
        cmd = self.run.call_args[0][0]
        self.assertIn('cej', cmd)
        self.assertIn(f'--password={CEJ_INFO[3]}', cmd)
        self.assertEqual(cmd[-2:], ['-e', 'SELECT 1;'])

    def test_run_cej_query_host_override(self):
        helpers.run_cej_query('SHOW REPLICA STATUS\\G', host='node2')
        cmd = self.run.call_args[0][0]
        self.assertEqual(cmd[cmd.index('-h') + 1], 'node2')
        self.assertEqual(cmd[-1], 'SHOW REPLICA STATUS\\G')

    def test_check_connection_ok(self):
        helpers.check_cej_connection()

    def test_check_connection_login_failure(self):
        self.run.side_effect = lambda cmd, **kw: subprocess.CompletedProcess(
            cmd, 1, stdout="ERROR 1698 (28000): Access denied for user 'root'"
        )
        with self.assertRaises(CMAPIBasicError) as ctx:
            helpers.check_cej_connection()
        self.assertIn('1698', ctx.exception.message)

    def test_check_connection_cej_error(self):
        self.get_cej_info.side_effect = CEJError('no user')
        with self.assertRaises(CMAPIBasicError):
            helpers.check_cej_connection()
        self.run.assert_not_called()


class TestRunPrechecks(unittest.TestCase):
    """Tests for install_es_helpers.run_prechecks."""

    def setUp(self):
        self.console = Console(quiet=True)

    def test_all_pass_returns_named_results(self):
        checks = [
            h.Precheck('a', 'a ok', lambda: 1, name='res_a'),
            h.Precheck('b', 'b ok', lambda: 'dropped'),
            h.Precheck('c', 'c ok', lambda: None, name='res_c'),
        ]
        self.assertEqual(
            h.run_prechecks(self.console, checks),
            {'res_a': 1, 'res_c': None},
        )

    def test_duplicate_names_rejected_before_running(self):
        called = []
        checks = [
            h.Precheck('a', 'a ok', lambda: called.append('a'), name='x'),
            h.Precheck('b', 'b ok', lambda: called.append('b'), name='x'),
        ]
        with self.assertRaises(ValueError):
            h.run_prechecks(self.console, checks)
        self.assertEqual(called, [])

    def test_non_cmapi_error_is_reraised(self):
        def fail():
            raise RuntimeError('unexpected')

        with self.assertRaises(RuntimeError):
            h.run_prechecks(self.console, [h.Precheck('a', 'a ok', fail)])

    def test_cmapi_error_exits_and_stops(self):
        called = []

        def fail():
            raise CMAPIBasicError('boom [not markup]')

        checks = [
            h.Precheck('a', 'a ok', fail),
            h.Precheck('b', 'b ok', lambda: called.append('b')),
        ]
        with self.assertRaises(typer.Exit) as ctx:
            h.run_prechecks(self.console, checks)
        self.assertEqual(ctx.exception.exit_code, 1)
        self.assertEqual(called, [])

    def test_typer_exit_is_propagated(self):
        def fail():
            raise typer.Exit(code=3)

        with self.assertRaises(typer.Exit) as ctx:
            h.run_prechecks(self.console, [h.Precheck('a', 'a ok', fail)])
        self.assertEqual(ctx.exception.exit_code, 3)


if __name__ == '__main__':
    unittest.main()
