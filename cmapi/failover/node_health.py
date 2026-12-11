"""Local health check of the ColumnStore processes on this node.

Failover decides that a peer is gone when the peer stops answering heartbeats.
The heartbeat is answered by CMAPI itself, so a node whose ColumnStore
processes have crashed (PrimProc, workernode, WriteEngineServer and so on)
keeps answering and is never failed over. NodeHealth lets the heartbeater stay
silent while the node can't serve queries, so the peers treat it the same way
as an unreachable node.
"""
import logging
import threading
import time
from typing import Callable, Optional

from cmapi_server.helpers import in_maintenance_state
from cmapi_server.managers.process import MCSProcessManager
from mcs_node_control.models.node_config import NodeConfig

# How long the processes have to be missing before the node is reported as
# unhealthy. Covers a quick restart by systemd or by an operator.
DEFAULT_PROCESS_FAILURE_GRACE_SECS = 10
# Don't scan the process table more often than this, heartbeats arrive
# every second from every peer.
DEFAULT_CHECK_INTERVAL_SECS = 2


class NodeHealth:
    """Tells if the MCS processes of this node are alive.

    The check only applies while the node is supposed to be running the
    processes: it is in the list of active nodes, the cluster is not in
    maintenance state, CMAPI is not starting or stopping the processes and no
    CMAPI transaction is open on this node (cluster wide operations such as
    an interactive "mcs cluster stop" stop processes on purpose inside one).
    An error while checking keeps the current state, so a bug here can never
    get a working node evicted.
    """

    def __init__(
        self,
        config,
        failure_grace: float = DEFAULT_PROCESS_FAILURE_GRACE_SECS,
        check_interval: float = DEFAULT_CHECK_INTERVAL_SECS,
        clock: Callable[[], float] = time.monotonic,
        txn_open: Optional[Callable[[], bool]] = None,
    ):
        self._config = config
        self._txn_open = txn_open
        self._failure_grace = failure_grace
        self._check_interval = check_interval
        self._clock = clock
        self._lock = threading.Lock()
        self._logger = logging.getLogger('node_health')
        self._last_check: Optional[float] = None
        self._missing_since: Optional[float] = None
        self._healthy = True

    def is_healthy(self) -> bool:
        with self._lock:
            now = self._clock()
            if (
                self._last_check is not None
                and now - self._last_check < self._check_interval
            ):
                return self._healthy
            self._last_check = now

            try:
                missing = self._get_missing_procs()
            except Exception:
                self._logger.warning(
                    'Failed to check the MCS processes, keeping the current '
                    'state.',
                    exc_info=True
                )
                return self._healthy

            if not missing:
                if not self._healthy:
                    self._logger.info(
                        'All expected MCS processes are running again, '
                        'answering heartbeats.'
                    )
                self._missing_since = None
                self._healthy = True
            else:
                if self._missing_since is None:
                    self._missing_since = now
                if now - self._missing_since >= self._failure_grace:
                    if self._healthy:
                        self._logger.error(
                            f'MCS processes {missing} are not running, '
                            'this node stops answering heartbeats so the '
                            'cluster can fail it over.'
                        )
                    self._healthy = False
            return self._healthy

    def _get_missing_procs(self) -> list[str]:
        """Get the missing processes or an empty list if no check is needed."""
        my_name = self._config.who_am_I()
        if my_name is None or my_name not in self._config.getActiveNodes():
            # Inactive nodes have their processes stopped on purpose and
            # have to keep answering to be activated again.
            return []
        if in_maintenance_state() or MCSProcessManager.is_busy():
            return []
        if self._txn_open is not None and self._txn_open():
            return []
        node_config = NodeConfig()
        return MCSProcessManager.get_missing_mcs_procs(
            is_primary=node_config.is_primary_node(),
            is_read_replica=node_config.am_i_read_replica(),
        )
