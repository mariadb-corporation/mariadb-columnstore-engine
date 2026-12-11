import unittest
from socket import socket
from struct import pack
from unittest.mock import MagicMock, patch

# pylint: disable=protected-access

from cmapi_server.constants import MCSProgs
from cmapi_server.managers.process import MCSProcessManager
from failover.heartbeater import HeartBeater
from failover.node_health import NodeHealth

ALL_PROGS = {prog.value: MagicMock() for prog in MCSProgs}


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, secs):
        self.now += secs


class NodeHealthTestCase(unittest.TestCase):

    def setUp(self):
        self.clock = FakeClock()
        self.config = MagicMock()
        self.config.who_am_I.return_value = 'node1'
        self.config.getActiveNodes.return_value = ['node1', 'node2', 'node3']
        patches = {
            'maintenance': patch(
                'failover.node_health.in_maintenance_state',
                return_value=False
            ),
            'manager': patch('failover.node_health.MCSProcessManager'),
            'node_config': patch('failover.node_health.NodeConfig'),
        }
        self.mocks = {}
        for name, patcher in patches.items():
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.manager = self.mocks['manager']
        self.manager.is_busy.return_value = False
        self.manager.get_missing_mcs_procs.return_value = []
        self.node_config = self.mocks['node_config'].return_value
        self.node_config.is_primary_node.return_value = False
        self.node_config.am_i_read_replica.return_value = False
        self.health = NodeHealth(
            self.config, failure_grace=10, check_interval=1, clock=self.clock
        )

    def _tick(self, secs=1):
        self.clock.advance(secs)
        return self.health.is_healthy()

    def test_healthy_when_nothing_missing(self):
        self.assertTrue(self.health.is_healthy())
        self.manager.get_missing_mcs_procs.assert_called_once_with(
            is_primary=False, is_read_replica=False
        )

    def test_primary_and_read_replica_flags_are_passed(self):
        self.node_config.is_primary_node.return_value = True
        self.node_config.am_i_read_replica.return_value = True
        self.health.is_healthy()
        self.manager.get_missing_mcs_procs.assert_called_once_with(
            is_primary=True, is_read_replica=True
        )

    def test_missing_process_is_tolerated_during_grace_period(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.assertTrue(self.health.is_healthy())
        self.assertTrue(self._tick(9))

    def test_unhealthy_after_grace_period(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.assertTrue(self.health.is_healthy())
        self.assertFalse(self._tick(10))
        self.assertFalse(self._tick(5))

    def test_recovers_when_process_is_back(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertFalse(self._tick(10))
        self.manager.get_missing_mcs_procs.return_value = []
        self.assertTrue(self._tick(1))

    def test_short_outage_restarts_the_grace_period(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self._tick(6)
        self.manager.get_missing_mcs_procs.return_value = []
        self.assertTrue(self._tick(1))
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.assertTrue(self._tick(1))
        self.assertTrue(self._tick(9))
        self.assertFalse(self._tick(1))

    def test_inactive_node_is_never_unhealthy(self):
        self.config.getActiveNodes.return_value = ['node2', 'node3']
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertTrue(self._tick(60))
        self.manager.get_missing_mcs_procs.assert_not_called()

    def test_node_without_a_name_is_never_unhealthy(self):
        self.config.who_am_I.return_value = None
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertTrue(self._tick(60))

    def test_maintenance_state_is_not_a_failure(self):
        self.mocks['maintenance'].return_value = True
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertTrue(self._tick(60))
        self.manager.get_missing_mcs_procs.assert_not_called()

    def test_running_start_or_stop_is_not_a_failure(self):
        self.manager.is_busy.return_value = True
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertTrue(self._tick(60))
        self.manager.get_missing_mcs_procs.assert_not_called()

    def test_open_transaction_is_not_a_failure(self):
        txn_open = MagicMock(return_value=True)
        health = NodeHealth(
            self.config, failure_grace=10, check_interval=1,
            clock=self.clock, txn_open=txn_open
        )
        self.manager.get_missing_mcs_procs.return_value = ['DMLProc']
        health.is_healthy()
        self.clock.advance(60)
        self.assertTrue(health.is_healthy())
        self.manager.get_missing_mcs_procs.assert_not_called()
        txn_open.return_value = False
        self.clock.advance(1)
        self.assertTrue(health.is_healthy())
        self.clock.advance(10)
        self.assertFalse(health.is_healthy())

    def test_grace_period_starts_after_the_operation_is_finished(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.manager.is_busy.return_value = True
        self.health.is_healthy()
        self._tick(60)
        self.manager.is_busy.return_value = False
        self.assertTrue(self._tick(1))
        self.assertFalse(self._tick(10))

    def test_check_error_on_healthy_node_stays_healthy(self):
        self.manager.get_missing_mcs_procs.side_effect = RuntimeError('boom')
        self.assertTrue(self.health.is_healthy())
        self.assertTrue(self._tick(60))

    def test_check_error_keeps_unhealthy_state(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.assertFalse(self._tick(10))
        self.manager.get_missing_mcs_procs.side_effect = RuntimeError('boom')
        self.assertFalse(self._tick(1))
        self.manager.get_missing_mcs_procs.side_effect = None
        self.manager.get_missing_mcs_procs.return_value = []
        self.assertTrue(self._tick(1))

    def test_check_error_keeps_the_grace_period(self):
        self.manager.get_missing_mcs_procs.return_value = ['PrimProc']
        self.health.is_healthy()
        self.manager.get_missing_mcs_procs.side_effect = RuntimeError('boom')
        self.assertTrue(self._tick(6))
        self.manager.get_missing_mcs_procs.side_effect = None
        self.assertFalse(self._tick(4))

    def test_result_is_cached_between_checks(self):
        self.health.is_healthy()
        self.clock.advance(0.5)
        self.health.is_healthy()
        self.assertEqual(1, self.manager.get_missing_mcs_procs.call_count)
        self.clock.advance(0.5)
        self.health.is_healthy()
        self.assertEqual(2, self.manager.get_missing_mcs_procs.call_count)


class HeartBeaterHealthTestCase(unittest.TestCase):

    def setUp(self):
        self.config = MagicMock()
        self.config.who_am_I.return_value = 'node1'

    def _heartbeater(self, health_check):
        hb = HeartBeater(self.config, MagicMock(), health_check=health_check)
        hb.logger = MagicMock()
        hb.sock = MagicMock(spec=socket)
        hb.sock.recvfrom.return_value = (
            pack('4sH', HeartBeater.areYouThereMsg, 7), ('10.0.0.2', 9051)
        )
        hb.send = MagicMock()
        return hb

    def test_answers_without_health_check(self):
        hb = self._heartbeater(None)
        hb._listenAndRespond()
        hb.send.assert_called_once()
        self.assertEqual('10.0.0.2', hb.send.call_args[0][1])

    def test_answers_when_healthy(self):
        hb = self._heartbeater(lambda: True)
        hb._listenAndRespond()
        hb.send.assert_called_once()

    def test_stays_silent_when_unhealthy(self):
        hb = self._heartbeater(lambda: False)
        hb._listenAndRespond()
        hb.send.assert_not_called()

    def test_answers_when_health_check_fails(self):
        def broken():
            raise RuntimeError('boom')
        hb = self._heartbeater(broken)
        hb._listenAndRespond()
        hb.send.assert_called_once()

    def test_unhealthy_node_still_records_answers_of_others(self):
        hb = self._heartbeater(lambda: False)
        hb.sock.recvfrom.return_value = (
            pack('4sH5s', HeartBeater.yesIAmMsg, 3, b'node2'),
            ('10.0.0.2', 9051)
        )
        hb._listenAndRespond()
        hb.history.gotHeartbeat.assert_called_once_with('node2', 3)


class MissingProcsTestCase(unittest.TestCase):

    def setUp(self):
        patcher = patch.object(MCSProcessManager, 'mcs_progs', ALL_PROGS)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _running(self, names):
        return patch.object(
            MCSProcessManager, 'get_running_mcs_procs',
            return_value=[{'name': n, 'pid': i} for i, n in enumerate(names)]
        )

    def test_nothing_missing_on_primary(self):
        names = [
            'workernode', 'PrimProc', 'WriteEngineServer',
            'controllernode', 'DMLProc', 'DDLProc',
        ]
        with self._running(names):
            self.assertEqual([], MCSProcessManager.get_missing_mcs_procs(True))

    def test_reports_missing_processes_sorted(self):
        with self._running(['workernode', 'controllernode', 'DDLProc']):
            self.assertEqual(
                ['DMLProc', 'PrimProc', 'WriteEngineServer'],
                MCSProcessManager.get_missing_mcs_procs(True)
            )

    def test_non_primary_does_not_need_primary_only_processes(self):
        with self._running(['workernode', 'PrimProc', 'WriteEngineServer']):
            self.assertEqual([], MCSProcessManager.get_missing_mcs_procs(False))

    def test_read_replica_does_not_need_write_engine(self):
        with self._running(['workernode', 'PrimProc']):
            self.assertEqual(
                [], MCSProcessManager.get_missing_mcs_procs(False, True)
            )
            self.assertEqual(
                ['WriteEngineServer'],
                MCSProcessManager.get_missing_mcs_procs(False, False)
            )

    def test_storage_manager_is_not_required(self):
        with self._running(['workernode', 'PrimProc', 'WriteEngineServer']):
            self.assertNotIn(
                'StorageManager',
                MCSProcessManager.get_missing_mcs_procs(False)
            )


class ProcessOperationTestCase(unittest.TestCase):

    def test_is_busy_while_operation_is_running(self):
        self.assertFalse(MCSProcessManager.is_busy())
        with MCSProcessManager.operation():
            self.assertTrue(MCSProcessManager.is_busy())
            with MCSProcessManager.operation():
                self.assertTrue(MCSProcessManager.is_busy())
            self.assertTrue(MCSProcessManager.is_busy())
        self.assertFalse(MCSProcessManager.is_busy())

    def test_not_busy_after_failed_operation(self):
        with self.assertRaises(RuntimeError):
            with MCSProcessManager.operation():
                raise RuntimeError('boom')
        self.assertFalse(MCSProcessManager.is_busy())

    def test_start_and_stop_node_are_tracked(self):
        seen = []

        def record(*args, **kwargs):
            seen.append(MCSProcessManager.is_busy())
            return True

        progs = {'workernode': MagicMock()}
        with patch.object(MCSProcessManager, 'mcs_progs', progs), \
                patch.object(MCSProcessManager, 'start', side_effect=record), \
                patch.object(MCSProcessManager, 'stop', side_effect=record), \
                patch.object(
                    MCSProcessManager, '_wait_for_workernodes',
                    return_value=True
                ):
            MCSProcessManager.start_node(is_primary=False, use_sudo=False)
            MCSProcessManager.stop_node(is_primary=False, use_sudo=False)
        self.assertEqual([True, True], seen)
        self.assertFalse(MCSProcessManager.is_busy())


if __name__ == '__main__':
    unittest.main()
