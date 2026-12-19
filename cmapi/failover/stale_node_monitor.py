"""Stop this node if the cluster has removed it while it was not looking.

When failover removes a node that is only frozen (CMAPI stopped, or the whole
host stalled) the node can't be told about it. When it wakes up its config
still lists it as the primary of a healthy cluster, its heartbeats are
answered by the other nodes, and its ColumnStore processes keep running next
to the new controllernode. This thread asks the other nodes for their config.
If a node has a newer config that doesn't list this node any more, this node
stops its processes and takes that config, so it stays out of the cluster
until it is added again.
"""
import logging
import threading
from typing import Optional

import requests

from cmapi_server.config_version import (
    get_cluster_nodes, get_config_version, is_active_member,
)
from cmapi_server.constants import CMAPI_CONF_PATH, DEFAULT_MCS_CONF_PATH
from cmapi_server.fencing import FENCE_SHUTDOWN_TIMEOUT
from cmapi_server.helpers import get_config_parser, get_current_key, get_version
from cmapi_server.managers.process import MCSProcessManager
from mcs_node_control.models.node_config import NodeConfig
from tracing.traced_session import get_traced_session

DEFAULT_CHECK_INTERVAL_SECS = 15
PEER_REQUEST_TIMEOUT_SECS = 5
# The removal has to be seen this many checks in a row, so a config that
# is being distributed right now is not taken for a removal.
REQUIRED_CONSECUTIVE_HITS = 2


class StaleNodeMonitor:

    def __init__(self, config, check_interval: float = DEFAULT_CHECK_INTERVAL_SECS):
        self._config = config
        self._check_interval = check_interval
        self._stop_event = threading.Event()
        self._runner = None
        self._hits = 0
        self._logger = logging.getLogger('stale_node_monitor')

    def start(self):
        self._stop_event.clear()
        if self._runner and self._runner.is_alive():
            return
        self._runner = threading.Thread(
            target=self.monitor, name='StaleNodeMonitor', daemon=True
        )
        self._runner.start()

    def stop(self):
        self._stop_event.set()
        if self._runner and threading.current_thread() is not self._runner:
            self._runner.join(timeout=self._check_interval + PEER_REQUEST_TIMEOUT_SECS)

    def monitor(self):
        self._logger.info('Starting the stale node monitor.')
        while not self._stop_event.is_set():
            try:
                self.check()
            except Exception:
                self._logger.error(
                    'Stale node monitor caught an exception.', exc_info=True
                )
            # wakes up at once when the monitor is stopped
            self._stop_event.wait(self._check_interval)
        self._logger.info('Stale node monitor exited normally.')

    def _get_peer_config(self, peer: str, headers: dict) -> Optional[str]:
        url = f'https://{peer}:8640/cmapi/{get_version()}/node/config'
        try:
            resp = get_traced_session().request(
                'GET', url, verify=False, headers=headers,
                timeout=PEER_REQUEST_TIMEOUT_SECS
            )
            resp.raise_for_status()
            return resp.json()['config']
        except (
            requests.RequestException, KeyError, ValueError, TypeError
        ) as err:
            self._logger.debug(f'Could not get the config of {peer}: {err}')
            return None

    def check(self) -> bool:
        """Check once, return True if this node stopped itself."""
        my_name = self._config.who_am_I()
        desired = self._config.getDesiredNodes()
        if my_name is None or len(desired) < 2:
            self._hits = 0
            return False

        node_config = NodeConfig()
        local_root = node_config.get_current_config_root(DEFAULT_MCS_CONF_PATH)
        my_names = set(node_config.get_network_addresses_and_names())
        if not is_active_member(local_root, my_names):
            # already deactivated, nothing left to stop
            self._hits = 0
            return False
        local_version = get_config_version(local_root)
        cluster_name_node = local_root.find('./ClusterName')
        if cluster_name_node is None or not cluster_name_node.text:
            self._hits = 0
            return False
        cluster_name = cluster_name_node.text
        headers = {
            'x-api-key': get_current_key(get_config_parser(CMAPI_CONF_PATH))
        }

        # Look at every reachable peer first and only act on the newest
        # config. One peer can still hold an older config that does not list
        # this node while another one already has the node back in.
        newest_version = local_version
        newest_root = None
        newest_xml = None
        newest_peer = None
        for peer in desired:
            if peer == my_name:
                continue
            peer_xml = self._get_peer_config(peer, headers)
            if peer_xml is None:
                continue
            try:
                peer_root = node_config.get_root_from_string(peer_xml)
            except Exception as err:
                self._logger.warning(
                    f'Could not parse the config of {peer}: {err}'
                )
                continue
            name = peer_root.find('./ClusterName')
            if name is None or name.text != cluster_name:
                continue
            peer_version = get_config_version(peer_root)
            if peer_version > newest_version:
                newest_version = peer_version
                newest_root = peer_root
                newest_xml = peer_xml
                newest_peer = peer

        if newest_root is None or my_names.intersection(
            get_cluster_nodes(newest_root)
        ):
            # nothing newer, or the newest config still has this node in it
            self._hits = 0
            return False

        self._hits += 1
        self._logger.warning(
            f'Node {newest_peer} has the newest config and it does not list '
            f'this node ({self._hits}/{REQUIRED_CONSECUTIVE_HITS} checks).'
        )
        if self._hits >= REQUIRED_CONSECUTIVE_HITS:
            self._fence_self(node_config, newest_xml)
            self._hits = 0
            return True
        return False

    def _fence_self(self, node_config: NodeConfig, new_config: str) -> None:
        self._logger.critical(
            'This node was removed from the cluster by failover. Stopping '
            'its ColumnStore processes and taking the current cluster config.'
        )
        # Stop first: if that fails nothing is changed and the next check
        # tries again.
        MCSProcessManager.stop_node(
            is_primary=node_config.is_primary_node(),
            timeout=FENCE_SHUTDOWN_TIMEOUT,
        )
        node_config.apply_config(
            config_filename=DEFAULT_MCS_CONF_PATH, xml_string=new_config
        )
