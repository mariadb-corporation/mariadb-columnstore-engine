import threading
import time
import unittest
from unittest.mock import MagicMock, patch

import requests

from cmapi_server import fencing
from cmapi_server.failover_agent import FailoverAgent


class FencingTestCase(unittest.TestCase):

    def setUp(self):
        patchers = [
            patch.object(fencing, 'get_config_parser'),
            patch.object(fencing, 'get_current_key', return_value='key'),
            patch.object(fencing, 'get_traced_session'),
        ]
        mocks = [p.start() for p in patchers]
        for p in patchers:
            self.addCleanup(p.stop)
        self.session = mocks[2].return_value

    def test_nothing_to_do_without_nodes(self):
        self.assertEqual({}, fencing.fence_nodes([]))
        self.session.request.assert_not_called()

    def test_every_node_is_fenced_once(self):
        result = fencing.fence_nodes(['10.0.0.2', '10.0.0.3', '10.0.0.2'])
        self.assertEqual(['10.0.0.2', '10.0.0.3'], list(result))
        self.assertEqual(2, self.session.request.call_count)

    def test_sends_shutdown_to_every_node(self):
        result = fencing.fence_nodes(['10.0.0.2', '10.0.0.3'])
        self.assertEqual({'10.0.0.2': True, '10.0.0.3': True}, result)
        urls = sorted(c.args[1] for c in self.session.request.call_args_list)
        self.assertEqual(2, len(urls))
        for url in urls:
            self.assertTrue(url.endswith('/node/shutdown'), url)
        kwargs = self.session.request.call_args.kwargs
        self.assertEqual({'x-api-key': 'key'}, kwargs['headers'])
        self.assertEqual(
            {'timeout': fencing.FENCE_SHUTDOWN_TIMEOUT}, kwargs['json']
        )

    def test_unreachable_node_is_reported_not_raised(self):
        def request(method, url, **kwargs):
            if '10.0.0.2' in url:
                raise requests.ConnectionError('down')
            return MagicMock()
        self.session.request.side_effect = request
        result = fencing.fence_nodes(['10.0.0.2', '10.0.0.3'])
        self.assertEqual({'10.0.0.2': False, '10.0.0.3': True}, result)

    def test_http_error_is_reported_not_raised(self):
        resp = MagicMock()
        resp.raise_for_status.side_effect = requests.HTTPError('422')
        self.session.request.return_value = resp
        self.assertEqual({'10.0.0.2': False}, fencing.fence_nodes(['10.0.0.2']))

    def test_unexpected_error_is_reported_not_raised(self):
        self.session.request.side_effect = RuntimeError('boom')
        self.assertEqual({'10.0.0.2': False}, fencing.fence_nodes(['10.0.0.2']))

    def test_does_not_wait_for_a_stuck_node(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def request(method, url, **kwargs):
            if '10.0.0.2' in url:
                release.wait(10)
            return MagicMock()
        self.session.request.side_effect = request
        started = time.monotonic()
        result = fencing.fence_nodes(
            ['10.0.0.2', '10.0.0.3'], join_timeout=0.3
        )
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual({'10.0.0.2': False, '10.0.0.3': True}, result)

    def test_bad_cmapi_config_is_not_fatal(self):
        with patch.object(
            fencing, 'get_config_parser', side_effect=OSError('no file')
        ):
            self.assertEqual(
                {'10.0.0.2': False}, fencing.fence_nodes(['10.0.0.2'])
            )


class FailoverAgentFencingTestCase(unittest.TestCase):

    def setUp(self):
        patchers = {
            'helpers': patch('cmapi_server.failover_agent.helpers'),
            'fencing': patch('cmapi_server.failover_agent.fencing'),
        }
        self.mocks = {}
        for name, patcher in patchers.items():
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.helpers = self.mocks['helpers']
        self.fencing = self.mocks['fencing']
        self.helpers.start_transaction.return_value = (
            True, 42, ['10.0.0.1', '10.0.0.3']
        )
        self.calls = []
        self.fencing.fence_nodes.side_effect = (
            lambda nodes: self.calls.append('fence')
        )
        self.helpers.update_revision_and_manager.side_effect = (
            lambda **kwargs: self.calls.append('revision')
        )
        self.helpers.broadcast_new_config.side_effect = (
            lambda **kwargs: self.calls.append('broadcast')
        )

    def test_evicted_nodes_are_fenced_before_the_new_config_is_sent(self):
        agent = FailoverAgent()
        txn_id, nodes = agent.startTransaction(remove_nodes=['10.0.0.2'])
        agent.commitTransaction(txn_id, nodes)
        self.fencing.fence_nodes.assert_called_once_with(['10.0.0.2'])
        self.assertEqual(['fence', 'revision', 'broadcast'], self.calls)

    def test_commit_starts_a_new_config_term(self):
        agent = FailoverAgent()
        txn_id, nodes = agent.startTransaction(remove_nodes=['10.0.0.2'])
        agent.commitTransaction(txn_id, nodes)
        self.helpers.update_revision_and_manager.assert_called_once_with(
            bump_term=True
        )

    def test_nothing_is_fenced_when_no_node_is_removed(self):
        agent = FailoverAgent()
        txn_id, nodes = agent.startTransaction(extra_nodes=['10.0.0.4'])
        agent.commitTransaction(txn_id, nodes)
        self.fencing.fence_nodes.assert_not_called()

    def test_rolled_back_transaction_fences_nothing(self):
        agent = FailoverAgent()
        txn_id, nodes = agent.startTransaction(remove_nodes=['10.0.0.2'])
        agent.rollbackTransaction(txn_id, nodes)
        agent.commitTransaction(txn_id, nodes)
        self.fencing.fence_nodes.assert_not_called()

    def test_transactions_do_not_share_evicted_nodes(self):
        self.helpers.start_transaction.side_effect = [
            (True, 1, ['10.0.0.1']), (True, 2, ['10.0.0.1'])
        ]
        agent = FailoverAgent()
        agent.startTransaction(remove_nodes=['10.0.0.2'])
        second, nodes = agent.startTransaction(remove_nodes=['10.0.0.3'])
        agent.commitTransaction(second, nodes)
        self.fencing.fence_nodes.assert_called_once_with(['10.0.0.3'])

    def test_abandoned_transaction_is_forgotten_by_the_next_one(self):
        self.helpers.start_transaction.side_effect = [
            (True, 1, ['10.0.0.1']), (True, 2, ['10.0.0.1'])
        ]
        agent = FailoverAgent()
        agent.startTransaction(remove_nodes=['10.0.0.2'])
        agent.startTransaction(remove_nodes=['10.0.0.3'])
        self.assertEqual({2: ['10.0.0.3']}, agent._evicted_nodes)

    def test_nodes_are_fenced_only_once(self):
        agent = FailoverAgent()
        txn_id, nodes = agent.startTransaction(remove_nodes=['10.0.0.2'])
        agent.commitTransaction(txn_id, nodes)
        agent.commitTransaction(txn_id, nodes)
        self.assertEqual(1, self.fencing.fence_nodes.call_count)


if __name__ == '__main__':
    unittest.main()
