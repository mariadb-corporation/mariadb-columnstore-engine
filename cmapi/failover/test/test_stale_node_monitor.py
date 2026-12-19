import unittest
from unittest.mock import MagicMock, patch

from lxml import etree
import requests

# pylint: disable=protected-access

from failover import stale_node_monitor
from failover.stale_node_monitor import StaleNodeMonitor

ME = '10.0.0.1'
PEERS = ['10.0.0.2', '10.0.0.3']


def make_config(revision, term, nodes, cluster='MyCluster', active=None):
    active = nodes if active is None else active
    nodes_xml = ''.join(f'<Node>{n}</Node>' for n in nodes)
    active_xml = ''.join(f'<Node>{n}</Node>' for n in active)
    return (
        f'<Columnstore><ConfigRevision>{revision}</ConfigRevision>'
        f'<ConfigTerm>{term}</ConfigTerm><ClusterName>{cluster}</ClusterName>'
        f'<DesiredNodes>{nodes_xml}</DesiredNodes>'
        f'<ActiveNodes>{active_xml}</ActiveNodes>'
        '<InactiveNodes/></Columnstore>'
    )


class StaleNodeMonitorTestCase(unittest.TestCase):

    def setUp(self):
        self.config = MagicMock()
        self.config.who_am_I.return_value = ME
        self.config.getDesiredNodes.return_value = [ME, *PEERS]
        self.local_xml = make_config(5, 1, [ME, *PEERS])
        self.peer_xml = {peer: self.local_xml for peer in PEERS}

        self.node_config = MagicMock()
        self.node_config.get_current_config_root.side_effect = (
            lambda *args, **kwargs: etree.fromstring(self.local_xml)
        )
        self.node_config.get_root_from_string.side_effect = etree.fromstring
        self.node_config.get_network_addresses_and_names.return_value = [ME]
        self.node_config.is_primary_node.return_value = True

        patchers = {
            'node_config_cls': patch.object(
                stale_node_monitor, 'NodeConfig',
                return_value=self.node_config
            ),
            'manager': patch.object(stale_node_monitor, 'MCSProcessManager'),
            'parser': patch.object(stale_node_monitor, 'get_config_parser'),
            'key': patch.object(
                stale_node_monitor, 'get_current_key', return_value='key'
            ),
        }
        self.mocks = {}
        for name, patcher in patchers.items():
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)

        self.monitor = StaleNodeMonitor(self.config, check_interval=0)
        self.monitor._get_peer_config = MagicMock(
            side_effect=lambda peer, headers: self.peer_xml.get(peer)
        )

    def removed_from_cluster(self):
        return make_config(7, 2, PEERS)

    def test_nothing_happens_in_a_healthy_cluster(self):
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()
        self.node_config.apply_config.assert_not_called()

    def test_removal_must_be_seen_twice_in_a_row(self):
        self.peer_xml = {p: self.removed_from_cluster() for p in PEERS}
        self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()
        self.assertTrue(self.monitor.check())

    def test_stops_processes_and_takes_the_new_config(self):
        removed = self.removed_from_cluster()
        self.peer_xml = {p: removed for p in PEERS}
        self.monitor.check()
        self.monitor.check()
        self.mocks['manager'].stop_node.assert_called_once()
        self.assertTrue(
            self.mocks['manager'].stop_node.call_args.kwargs['is_primary']
        )
        self.node_config.apply_config.assert_called_once()
        self.assertEqual(
            removed, self.node_config.apply_config.call_args.kwargs['xml_string']
        )

    def test_config_is_not_taken_when_processes_did_not_stop(self):
        self.peer_xml = {p: self.removed_from_cluster() for p in PEERS}
        self.mocks['manager'].stop_node.side_effect = RuntimeError('busy')
        self.monitor.check()
        with self.assertRaises(RuntimeError):
            self.monitor.check()
        self.node_config.apply_config.assert_not_called()

    def test_a_single_report_in_between_resets_the_counter(self):
        removed = self.removed_from_cluster()
        self.peer_xml = {p: removed for p in PEERS}
        self.monitor.check()
        self.peer_xml = {p: self.local_xml for p in PEERS}
        self.monitor.check()
        self.peer_xml = {p: removed for p in PEERS}
        self.assertFalse(self.monitor.check())

    def test_newer_config_with_this_node_in_it_is_fine(self):
        newer = make_config(8, 2, [ME, *PEERS])
        self.peer_xml = {p: newer for p in PEERS}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_newest_config_with_this_node_in_it_wins_over_an_older_one(self):
        # one peer still has the config that dropped this node, another one
        # already has the node back in a newer config
        self.peer_xml = {
            PEERS[0]: self.removed_from_cluster(),
            PEERS[1]: make_config(8, 2, [ME, *PEERS]),
        }
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()
        self.node_config.apply_config.assert_not_called()

    def test_peer_order_does_not_matter_for_the_newest_config(self):
        self.peer_xml = {
            PEERS[0]: make_config(8, 2, [ME, *PEERS]),
            PEERS[1]: self.removed_from_cluster(),
        }
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_the_newest_config_is_the_one_that_gets_applied(self):
        newest = make_config(9, 2, PEERS)
        self.peer_xml = {
            PEERS[0]: self.removed_from_cluster(), PEERS[1]: newest
        }
        self.monitor.check()
        self.assertTrue(self.monitor.check())
        self.assertEqual(
            newest, self.node_config.apply_config.call_args.kwargs['xml_string']
        )

    def test_older_config_without_this_node_is_ignored(self):
        older = make_config(3, 0, PEERS)
        self.peer_xml = {p: older for p in PEERS}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_other_cluster_is_ignored(self):
        other = make_config(9, 9, PEERS, cluster='other')
        self.peer_xml = {p: other for p in PEERS}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_unreachable_peers_are_ignored(self):
        self.peer_xml = {}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_one_reachable_peer_is_enough(self):
        self.peer_xml = {PEERS[1]: self.removed_from_cluster()}
        self.monitor.check()
        self.assertTrue(self.monitor.check())

    def test_peer_with_invalid_xml_is_skipped(self):
        self.peer_xml = {
            PEERS[0]: 'not xml', PEERS[1]: self.removed_from_cluster()
        }
        self.monitor.check()
        self.assertTrue(self.monitor.check())

    def test_cluster_without_a_name_is_left_alone(self):
        self.local_xml = self.local_xml.replace(
            '<ClusterName>MyCluster</ClusterName>', ''
        )
        self.peer_xml = {p: self.removed_from_cluster() for p in PEERS}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_stop_does_not_wait_for_the_check_interval(self):
        monitor = StaleNodeMonitor(self.config, check_interval=60)
        monitor.check = MagicMock(return_value=False)
        monitor.start()
        monitor.stop()
        self.assertFalse(monitor._runner.is_alive())

    def test_deactivated_node_has_nothing_to_stop(self):
        self.local_xml = make_config(5, 1, [ME, *PEERS], active=PEERS)
        self.peer_xml = {p: self.removed_from_cluster() for p in PEERS}
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.mocks['manager'].stop_node.assert_not_called()

    def test_node_without_a_cluster_is_left_alone(self):
        self.config.getDesiredNodes.return_value = [ME]
        for _ in range(3):
            self.assertFalse(self.monitor.check())
        self.monitor._get_peer_config.assert_not_called()

    def test_node_without_a_name_is_left_alone(self):
        self.config.who_am_I.return_value = None
        self.assertFalse(self.monitor.check())
        self.monitor._get_peer_config.assert_not_called()


class PeerConfigTestCase(unittest.TestCase):

    def setUp(self):
        self.monitor = StaleNodeMonitor(MagicMock())
        patcher = patch.object(stale_node_monitor, 'get_traced_session')
        self.session = patcher.start().return_value
        self.addCleanup(patcher.stop)

    def test_returns_the_config_text(self):
        self.session.request.return_value.json.return_value = {
            'config': '<Columnstore/>'
        }
        self.assertEqual(
            '<Columnstore/>', self.monitor._get_peer_config('10.0.0.2', {})
        )

    def test_returns_none_when_the_peer_is_down(self):
        self.session.request.side_effect = requests.ConnectionError('down')
        self.assertIsNone(self.monitor._get_peer_config('10.0.0.2', {}))

    def test_returns_none_when_the_answer_is_not_an_object(self):
        self.session.request.return_value.json.return_value = ['config']
        self.assertIsNone(self.monitor._get_peer_config('10.0.0.2', {}))

    def test_returns_none_on_an_unexpected_answer(self):
        self.session.request.return_value.json.return_value = {'x': 1}
        self.assertIsNone(self.monitor._get_peer_config('10.0.0.2', {}))


if __name__ == '__main__':
    unittest.main()
