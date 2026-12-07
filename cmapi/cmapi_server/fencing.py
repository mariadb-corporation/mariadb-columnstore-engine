"""Fence the nodes that failover has removed from the cluster.

A node that misses heartbeats is dropped from the config, and the new config
is only sent to the nodes that are left. If the dropped node is still alive
(it was just too slow to answer, or only CMAPI was stuck) it keeps its
ColumnStore processes running, including its own controllernode, and the
cluster ends up with two DBRM masters over the same dbroots. So before
the survivors take over we ask the dropped node to stop its processes.
It is best effort: when the node can't be reached it is either down already
or it fences itself when CMAPI comes back, see failover/stale_node_monitor.py.
"""
import logging
import threading
import time
from typing import Iterable

import requests

from cmapi_server.constants import CMAPI_CONF_PATH
from cmapi_server.helpers import get_config_parser, get_current_key, get_version
from tracing.traced_session import get_traced_session

# How long the fenced node waits for DMLProc to finish its writes. The node
# is already considered gone by the cluster, so don't wait for long.
FENCE_SHUTDOWN_TIMEOUT = 10
# Request timeout: connect and read, a stuck CMAPI accepts the connection
# but never answers.
FENCE_REQUEST_TIMEOUT = (5, 30)
# Failover does not wait longer than this for all the nodes to be fenced.
FENCE_JOIN_TIMEOUT = 30


def _fence_node(node: str, headers: dict, version: str, fenced: dict) -> None:
    url = f'https://{node}:8640/cmapi/{version}/node/shutdown'
    try:
        resp = get_traced_session().request(
            'PUT', url, verify=False, headers=headers,
            json={'timeout': FENCE_SHUTDOWN_TIMEOUT},
            timeout=FENCE_REQUEST_TIMEOUT
        )
        resp.raise_for_status()
    except requests.RequestException as err:
        logging.warning(f'Fencing: could not stop node {node}: {err}')
        fenced[node] = False
    except Exception:
        logging.error(f'Fencing: unexpected error with node {node}', exc_info=True)
        fenced[node] = False
    else:
        logging.info(f'Fencing: node {node} stopped its processes.')
        fenced[node] = True


def fence_nodes(
    nodes: Iterable[str], config_filename: str = CMAPI_CONF_PATH,
    join_timeout: float = FENCE_JOIN_TIMEOUT
) -> dict[str, bool]:
    """Ask the nodes to stop their ColumnStore processes.

    Never raises and never waits longer than join_timeout.

    :param nodes: nodes that were removed from the cluster
    :param config_filename: cmapi config path to read the api key from
    :param join_timeout: max time to wait for all of the nodes, seconds
    :return: node -> True if the node confirmed that it stopped
    """
    # without duplicates, keeping the order
    nodes = list(dict.fromkeys(nodes))
    fenced: dict[str, bool] = {}
    if not nodes:
        return fenced
    try:
        headers = {
            'x-api-key': get_current_key(get_config_parser(config_filename))
        }
        version = get_version()
    except Exception:
        logging.error('Fencing: could not read the cmapi config.', exc_info=True)
        return {node: False for node in nodes}

    threads = [
        threading.Thread(
            target=_fence_node, args=(node, headers, version, fenced),
            name=f'Fence-{node}', daemon=True
        )
        for node in nodes
    ]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + join_timeout
    for thread in threads:
        thread.join(max(0, deadline - time.monotonic()))
    for node in nodes:
        if node not in fenced:
            logging.warning(
                f'Fencing: node {node} did not answer in {join_timeout}s, '
                'not waiting for it any longer.'
            )
    return {node: fenced.get(node, False) for node in nodes}
