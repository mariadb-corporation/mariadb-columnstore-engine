import subprocess
import unittest
from unittest.mock import patch

import typer
from lxml import etree
from rich.console import Console

from cmapi_server import helpers
from cmapi_server.exceptions import CEJError, CMAPIBasicError
from cmapi_server.managers import replication
from cmapi_server.managers.replication import ReplicationManager
from cmapi_server.managers.upgrade import preinstall
from cmapi_server.managers.upgrade.preinstall import PreInstallManager
from mcs_cluster_tool import install_es_helpers as h
from mcs_cluster_tool import tools_commands as tc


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
        helpers.run_cej_query(
            'SHOW REPLICA STATUS', host='node2', column_names=True
        )
        cmd = self.run.call_args[0][0]
        self.assertEqual(cmd[cmd.index('-h') + 1], 'node2')
        self.assertIn('-s', cmd)
        self.assertNotIn('-sN', cmd)

    def test_run_local_root_query_no_credentials(self):
        helpers.run_local_root_query('SHOW REPLICA STATUS', column_names=True)
        cmd = self.run.call_args[0][0]
        for opt in ('-h', '-u', '-P'):
            self.assertNotIn(opt, cmd)
        self.assertFalse(any(a.startswith('--password') for a in cmd))
        self.get_cej_info.assert_not_called()

    def test_stderr_not_mixed_into_successful_output(self):
        self.run.side_effect = lambda cmd, **kw: subprocess.CompletedProcess(
            cmd, 0, stdout=REPLICA_OK,
            stderr='mariadb: Deprecated program name.\n',
        )
        success, output = helpers.run_local_root_query(
            'SHOW REPLICA STATUS', column_names=True
        )
        self.assertTrue(success)
        self.assertEqual(output, REPLICA_OK)

    def test_stderr_returned_on_failure(self):
        self.run.side_effect = lambda cmd, **kw: subprocess.CompletedProcess(
            cmd, 1, stdout='', stderr='ERROR 1698 (28000): Access denied\n',
        )
        success, output = helpers.run_local_root_query('SELECT 1;')
        self.assertFalse(success)
        self.assertIn('1698', output)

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


# Real `mariadb -s -e 'SHOW REPLICA STATUS'` output of a healthy replica
# (MariaDB ES, all 56 columns in server order), IPs anonymized.
REPLICA_STATUS_COLUMNS = [
    ('Slave_IO_State', 'Waiting for master to send event'),
    ('Master_Host', '192.168.10.11'),
    ('Master_User', 'replication'),
    ('Master_Port', '3306'),
    ('Connect_Retry', '60'),
    ('Master_Log_File', 'mariadb-bin.000001'),
    ('Read_Master_Log_Pos', '2896'),
    ('Relay_Log_File', 'mariadb-relay.000002'),
    ('Relay_Log_Pos', '3197'),
    ('Relay_Master_Log_File', 'mariadb-bin.000001'),
    ('Slave_IO_Running', 'Yes'),
    ('Slave_SQL_Running', 'Yes'),
    ('Replicate_Do_DB', ''),
    ('Replicate_Ignore_DB', ''),
    ('Replicate_Do_Table', ''),
    ('Replicate_Ignore_Table', ''),
    ('Replicate_Wild_Do_Table', ''),
    ('Replicate_Wild_Ignore_Table', ''),
    ('Last_Errno', '0'),
    ('Last_Error', ''),
    ('Skip_Counter', '0'),
    ('Exec_Master_Log_Pos', '2896'),
    ('Relay_Log_Space', '3504'),
    ('Until_Condition', 'None'),
    ('Until_Log_File', ''),
    ('Until_Log_Pos', '0'),
    ('Master_SSL_Allowed', 'No'),
    ('Master_SSL_CA_File', ''),
    ('Master_SSL_CA_Path', ''),
    ('Master_SSL_Cert', ''),
    ('Master_SSL_Cipher', ''),
    ('Master_SSL_Key', ''),
    ('Seconds_Behind_Master', '0'),
    ('Master_SSL_Verify_Server_Cert', 'No'),
    ('Last_IO_Errno', '0'),
    ('Last_IO_Error', ''),
    ('Last_SQL_Errno', '0'),
    ('Last_SQL_Error', ''),
    ('Replicate_Ignore_Server_Ids', ''),
    ('Master_Server_Id', '1'),
    ('Master_SSL_Crl', ''),
    ('Master_SSL_Crlpath', ''),
    ('Using_Gtid', 'Slave_Pos'),
    ('Gtid_IO_Pos', '0-1-12'),
    ('Replicate_Do_Domain_Ids', ''),
    ('Replicate_Ignore_Domain_Ids', ''),
    ('Parallel_Mode', 'optimistic'),
    ('SQL_Delay', '0'),
    ('SQL_Remaining_Delay', 'NULL'),
    ('Slave_SQL_Running_State',
     'Slave has read all relay log; waiting for more updates'),
    ('Slave_DDL_Groups', '12'),
    ('Slave_Non_Transactional_Groups', '0'),
    ('Slave_Transactional_Groups', '0'),
    ('Replicate_Rewrite_DB', ''),
    ('Connects_Tried', '1'),
    ('Master_Retry_Count', '100000'),
]


def to_batch(**overrides: str) -> str:
    """Build `mariadb -s` batch output (tab-separated header + values)."""
    names = [name for name, _ in REPLICA_STATUS_COLUMNS]
    unknown = set(overrides) - set(names)
    assert not unknown, f'unknown columns: {unknown}'
    values = [overrides.get(name, value) for name, value in REPLICA_STATUS_COLUMNS]
    return '\t'.join(names) + '\n' + '\t'.join(values) + '\n'


REPLICA_OK = to_batch()


class TestGetReplicaStatus(unittest.TestCase):
    """Tests for ReplicationManager.get_replica_status.

    ``run_cej_query`` here stands for whichever connection succeeded: root
    socket is mocked to fail, so the CEJ fallback result is used, except in
    the dedicated root socket tests.
    """

    def setUp(self):
        patcher = patch.object(replication, 'run_cej_query')
        patcher_root = patch.object(
            replication, 'run_local_root_query',
            return_value=(False, 'ERROR 1698 (28000)'),
        )
        self.addCleanup(patcher.stop)
        self.addCleanup(patcher_root.stop)
        self.run_cej_query = patcher.start()
        self.run_root = patcher_root.start()

    def test_root_socket_used_first(self):
        self.run_root.return_value = (True, REPLICA_OK)
        status = ReplicationManager.get_replica_status()
        self.assertTrue(status['configured'])
        self.assertEqual(status['issues'], [])
        self.run_cej_query.assert_not_called()

    def test_both_fail_reports_both_and_hint(self):
        self.run_cej_query.return_value = (
            False,
            'ERROR 1227 (42000): Access denied; you need (at least one of) '
            'the SUPER, SLAVE MONITOR privilege(s) for this operation',
        )
        with self.assertRaises(CMAPIBasicError) as ctx:
            ReplicationManager.get_replica_status()
        msg = ctx.exception.message
        self.assertIn('1698', msg)
        self.assertIn('SLAVE MONITOR privilege', msg)
        self.assertIn('grant SLAVE MONITOR', msg)

    def test_not_configured(self):
        self.run_cej_query.return_value = (True, '')
        status = ReplicationManager.get_replica_status()
        self.assertFalse(status['configured'])
        self.assertEqual(status['issues'], [])

    def test_healthy(self):
        self.run_cej_query.return_value = (True, REPLICA_OK)
        status = ReplicationManager.get_replica_status()
        self.assertTrue(status['configured'])
        self.assertEqual(status['issues'], [])
        self.assertEqual(status['io_running'], 'Yes')
        self.assertEqual(status['sql_running'], 'Yes')
        self.assertTrue(self.run_cej_query.call_args[1]['column_names'])

    def test_broken(self):
        self.run_cej_query.return_value = (
            True,
            to_batch(
                Slave_IO_Running='Connecting',
                Last_IO_Error='error connecting to master',
                Seconds_Behind_Master='NULL',
            ),
        )
        issues = ReplicationManager.get_replica_status()['issues']
        self.assertEqual(len(issues), 2)
        self.assertIn("'Connecting'", issues[0])

    def test_sql_error_with_escaped_newline(self):
        # Batch mode escapes newlines in values, so a multi-line error
        # message stays on one physical line and doesn't break parsing.
        self.run_cej_query.return_value = (
            True,
            to_batch(
                Slave_SQL_Running='No',
                Last_SQL_Errno='1146',
                Last_SQL_Error="Error 'Table t1 doesn't exist'\\nquery: x",
            ),
        )
        status = ReplicationManager.get_replica_status()
        self.assertEqual(status['sql_running'], 'No')
        self.assertEqual(len(status['issues']), 2)
        self.assertIn("Table t1 doesn't exist", status['issues'][1])

    def test_fixture_matches_real_column_count(self):
        header, values = REPLICA_OK.splitlines()
        self.assertEqual(len(header.split('\t')), 56)
        self.assertEqual(len(values.split('\t')), 56)

    def test_lag_reported(self):
        self.run_cej_query.return_value = (
            True,
            to_batch(Seconds_Behind_Master='42'),
        )
        issues = ReplicationManager.get_replica_status()['issues']
        self.assertEqual(issues, ['Replication lag: 42s behind source'])

    def test_query_failure_raises(self):
        self.run_cej_query.return_value = (False, 'ERROR 1698 (28000)')
        with self.assertRaises(CMAPIBasicError) as ctx:
            ReplicationManager.get_replica_status()
        self.assertIn('1698', ctx.exception.message)


class TestIsSameHost(unittest.TestCase):
    """Tests for install_es_helpers.is_same_host."""

    @staticmethod
    def _fake_resolve(host):
        table = {
            'mcs1': ['192.168.10.11'], '192.168.10.11': ['192.168.10.11'],
            'mcs2': ['192.168.10.12'], '192.168.10.12': ['192.168.10.12'],
        }
        return table.get(host, [])

    def test_hostname_vs_ip(self):
        with patch.object(
            h.NetworkManager, 'resolve_hostname_to_ips',
            side_effect=self._fake_resolve,
        ):
            self.assertTrue(h.is_same_host('192.168.10.11', 'mcs1'))
            self.assertFalse(h.is_same_host('192.168.10.12', 'mcs1'))
            self.assertFalse(h.is_same_host('unknown1', 'unknown2'))
            self.assertTrue(h.is_same_host('unknown1', 'unknown1'))


class TestPrecheckReplication(unittest.TestCase):
    """Tests for tools_commands.precheck_replication."""

    NODES = ['192.168.10.11', '192.168.10.12', '192.168.10.13']

    def setUp(self):
        root = etree.fromstring(
            '<Columnstore><PrimaryNode>mcs1</PrimaryNode></Columnstore>'
        )
        patcher_nc = patch('mcs_node_control.models.node_config.NodeConfig')
        patcher_same = patch.object(
            tc, 'is_same_host', side_effect=lambda a, b: a == '192.168.10.11'
        )
        patcher_client = patch.object(tc, 'build_node_client')
        for p in (patcher_nc, patcher_same, patcher_client):
            self.addCleanup(p.stop)
        patcher_nc.start().return_value.get_current_config_root.return_value = root
        patcher_same.start()
        self.client = patcher_client.start()
        self.get_status = self.client.return_value.get_replica_status

    def test_single_node_skipped(self):
        tc.precheck_replication(['192.168.10.11'])
        self.client.assert_not_called()

    def test_primary_excluded_and_ok(self):
        self.get_status.return_value = {
            'configured': True, 'issues': [],
            'io_running': 'Yes', 'sql_running': 'Yes',
        }
        tc.precheck_replication(self.NODES)
        called_nodes = [c[0][0] for c in self.client.call_args_list]
        self.assertEqual(called_nodes, ['192.168.10.12', '192.168.10.13'])

    def test_issues_raise(self):
        self.get_status.return_value = {
            'configured': True, 'issues': ['IO thread not running'],
        }
        with self.assertRaises(CMAPIBasicError) as ctx:
            tc.precheck_replication(self.NODES)
        self.assertIn('192.168.10.12', ctx.exception.message)

    def test_api_error_raises(self):
        self.get_status.side_effect = CMAPIBasicError('ERROR 1698')
        with self.assertRaises(CMAPIBasicError) as ctx:
            tc.precheck_replication(self.NODES)
        self.assertIn('1698', ctx.exception.message)

    def test_primary_not_matching_raises(self):
        with patch.object(tc, 'is_same_host', return_value=False):
            with self.assertRaises(CMAPIBasicError):
                tc.precheck_replication(self.NODES)
        self.client.assert_not_called()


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
