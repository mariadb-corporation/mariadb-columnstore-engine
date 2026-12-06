"""Ordering of the Columnstore.xml versions inside a cluster.

A config is identified by (ConfigTerm, ConfigRevision). The revision grows
with every cluster operation. The term grows only when failover takes over
(a node is evicted or the primary is moved). A node that was evicted while it
was unreachable keeps the old term, so whatever it publishes later loses
against the config of the nodes that took over, even when its own revision
has grown past theirs.

ConfigTerm is optional in the xml: a config without it (written by an older
CMAPI) has term 0 and is never checked by the term.
"""
from typing import Iterable, NamedTuple, Optional

from lxml import etree


class ConfigVersion(NamedTuple):
    term: int
    revision: int


def _get_int(root: etree._Element, tag: str) -> Optional[int]:
    node = root.find(f'./{tag}')
    if node is None or node.text is None:
        return None
    try:
        return int(node.text)
    except ValueError:
        return None


def get_config_version(root: etree._Element) -> ConfigVersion:
    """Get (term, revision) of the config, a missing tag counts as 0."""
    return ConfigVersion(
        term=_get_int(root, 'ConfigTerm') or 0,
        revision=_get_int(root, 'ConfigRevision') or 0,
    )


def get_cluster_nodes(root: etree._Element) -> set[str]:
    """Get all the nodes the config knows about, active or not."""
    return {
        node.text for tag in ('DesiredNodes', 'ActiveNodes', 'InactiveNodes')
        for node in root.findall(f'./{tag}/Node')
        if node.text
    }


def is_active_member(root: etree._Element, my_names: Iterable[str]) -> bool:
    """Check if one of the names is in the list of active nodes."""
    active = {node.text for node in root.findall('./ActiveNodes/Node')}
    return bool(active.intersection(my_names))


def get_stale_config_reason(
    local_root: etree._Element,
    incoming_root: etree._Element,
    my_names: Iterable[str],
) -> Optional[str]:
    """Tell why the incoming config must not replace the local one.

    The check only protects a node that is an active member of a cluster
    of 2+ nodes. A new, standalone or deactivated node has no state to
    protect and has to accept the config it is given.

    :return: reason if the incoming config is stale, None if it is fine
    """
    local_name = local_root.find('./ClusterName')
    incoming_name = incoming_root.find('./ClusterName')
    if (
        local_name is None or incoming_name is None
        or local_name.text != incoming_name.text
    ):
        return None
    if len(local_root.findall('./DesiredNodes/Node')) < 2:
        return None
    if not is_active_member(local_root, my_names):
        return None

    local = get_config_version(local_root)
    incoming = get_config_version(incoming_root)
    has_term = incoming_root.find('./ConfigTerm') is not None
    if has_term and incoming.term < local.term:
        return (
            f'config term {incoming.term} is older than the local term '
            f'{local.term}, it was made by a node that was removed from '
            'the cluster by failover'
        )
    if (not has_term or incoming.term == local.term) and (
        incoming.revision < local.revision
    ):
        return (
            f'config revision {incoming.revision} is older than the local '
            f'revision {local.revision}'
        )
    return None
