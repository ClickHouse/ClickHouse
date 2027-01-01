import os
import uuid

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.mock_servers import start_mock_servers

cluster = ClickHouseCluster(__file__)

# Must match <jdbc_bridge><port> in configs/jdbc_bridge.xml.
MOCK_BRIDGE_PORT = 9020

node = cluster.add_instance("node", main_configs=["configs/jdbc_bridge.xml"])


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        start_mock_servers(
            cluster,
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "mocks"),
            [("bridge.py", "node", MOCK_BRIDGE_PORT)],
        )
        yield cluster
    finally:
        cluster.shutdown()


def test_concurrent_first_reads(started_cluster):
    # All queries to a table share one bridge helper, which caches the identifier quoting style.
    # The mock answers only when both reads have asked for it, so both find the cache empty and fill it.
    # There must be no other read from the table before them.
    table = f"jdbc_{uuid.uuid4().hex}"
    node.query(f"CREATE TABLE {table} (id UInt8) ENGINE = JDBC('{table}', '', 't')")

    reads = [
        node.get_query_request(f"SELECT id FROM {table} ORDER BY id") for _ in range(2)
    ]
    for read in reads:
        assert read.get_answer() == "1\n2\n3\n"

    node.query(f"DROP TABLE {table}")
