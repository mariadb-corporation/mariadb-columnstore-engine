import os
import tempfile
import unittest
from unittest.mock import patch

from lxml import etree

from cmapi_server import helpers
from cmapi_server.config_version import (
    ConfigVersion, get_cluster_nodes, get_config_version,
    get_stale_config_reason,
)
from mcs_node_control.models.node_config import NodeConfig

ME = '10.0.0.1'


def make_config(
    revision=5, term=None, desired=('10.0.0.1', '10.0.0.2', '10.0.0.3'),
    active=None, cluster='MyCluster'
):
    active = desired if active is None else active
    term_tag = '' if term is None else f'<ConfigTerm>{term}</ConfigTerm>'
    desired_xml = ''.join(f'<Node>{n}</Node>' for n in desired)
    active_xml = ''.join(f'<Node>{n}</Node>' for n in active)
    return etree.fromstring(
        f'<Columnstore><ConfigRevision>{revision}</ConfigRevision>{term_tag}'
        f'<ClusterManager>{desired[0]}</ClusterManager>'
        f'<ClusterName>{cluster}</ClusterName>'
        f'<DesiredNodes>{desired_xml}</DesiredNodes>'
        f'<ActiveNodes>{active_xml}</ActiveNodes>'
        '<InactiveNodes/></Columnstore>'
    )


class ConfigVersionTestCase(unittest.TestCase):

    def test_version_defaults_to_zero(self):
        root = etree.fromstring('<Columnstore/>')
        self.assertEqual(ConfigVersion(0, 0), get_config_version(root))

    def test_version_order_is_term_first(self):
        self.assertGreater(
            get_config_version(make_config(revision=1, term=2)),
            get_config_version(make_config(revision=9, term=1))
        )

    def test_cluster_nodes_include_inactive_nodes(self):
        root = make_config(desired=('a', 'b'), active=('a',))
        etree.SubElement(root.find('./InactiveNodes'), 'Node').text = 'b'
        self.assertEqual({'a', 'b'}, get_cluster_nodes(root))


class StaleConfigReasonTestCase(unittest.TestCase):

    def reason(self, local, incoming, names=(ME,)):
        return get_stale_config_reason(local, incoming, names)

    def test_same_config_is_accepted(self):
        # the node that runs an operation sends the config to itself too
        local = make_config(revision=5, term=1)
        self.assertIsNone(self.reason(local, make_config(revision=5, term=1)))

    def test_newer_revision_is_accepted(self):
        self.assertIsNone(
            self.reason(make_config(revision=5), make_config(revision=6))
        )

    def test_older_revision_is_rejected(self):
        self.assertIn(
            'revision 4',
            self.reason(make_config(revision=5), make_config(revision=4))
        )

    def test_older_term_is_rejected_even_with_higher_revision(self):
        # a removed node that ran several operations on its own
        reason = self.reason(
            make_config(revision=5, term=2), make_config(revision=9, term=1)
        )
        self.assertIn('term 1', reason)

    def test_newer_term_is_accepted_even_with_lower_revision(self):
        self.assertIsNone(self.reason(
            make_config(revision=9, term=1), make_config(revision=5, term=2)
        ))

    def test_config_without_term_is_checked_by_revision_only(self):
        local = make_config(revision=5, term=3)
        self.assertIsNone(self.reason(local, make_config(revision=6)))
        self.assertIn(
            'revision 4', self.reason(local, make_config(revision=4))
        )

    def test_local_config_without_term_counts_as_term_zero(self):
        self.assertIsNone(self.reason(
            make_config(revision=5), make_config(revision=5, term=1)
        ))
        self.assertIn('term 0', self.reason(
            make_config(revision=5, term=1), make_config(revision=9, term=0)
        ))

    def test_other_cluster_is_not_checked(self):
        self.assertIsNone(self.reason(
            make_config(revision=9, term=3, cluster='one'),
            make_config(revision=1, term=0, cluster='two')
        ))

    def test_single_node_accepts_anything(self):
        local = make_config(revision=9, term=3, desired=(ME,))
        self.assertIsNone(self.reason(local, make_config(revision=1)))

    def test_inactive_node_accepts_anything(self):
        # a removed node has to take the config it is given when it is
        # added back to the cluster
        local = make_config(
            revision=9, term=3, active=('10.0.0.2', '10.0.0.3')
        )
        self.assertIsNone(self.reason(local, make_config(revision=1)))

    def test_node_is_found_by_any_of_its_names(self):
        local = make_config(revision=5)
        self.assertIn(
            'revision',
            self.reason(local, make_config(revision=4), ('host', ME))
        )


class UpdateRevisionTestCase(unittest.TestCase):

    def setUp(self):
        fd, self.path = tempfile.mkstemp(suffix='.xml')
        os.close(fd)
        self.addCleanup(os.remove, self.path)
        patcher = patch.object(
            NodeConfig, 'get_module_net_address', return_value=ME
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def bump(self, **kwargs):
        helpers.update_revision_and_manager(self.path, self.path, **kwargs)
        return get_config_version(etree.parse(self.path).getroot())

    def write(self, root):
        with open(self.path, 'w') as f:
            f.write(etree.tostring(root, encoding='unicode'))

    def test_revision_grows_and_term_is_kept_by_default(self):
        self.write(make_config(revision=5, term=2))
        self.assertEqual(ConfigVersion(2, 6), self.bump())

    def test_bump_term_adds_the_missing_tag(self):
        self.write(make_config(revision=5))
        self.assertEqual(ConfigVersion(1, 6), self.bump(bump_term=True))

    def test_bump_term_increments_the_term(self):
        self.write(make_config(revision=5, term=2))
        self.assertEqual(ConfigVersion(3, 6), self.bump(bump_term=True))


if __name__ == '__main__':
    unittest.main()
