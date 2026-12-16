# pylint: disable=line-too-long
# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
upstream_node = cluster.add_instance("upstream_node")
old_node = cluster.add_instance(
    "old_node",
    image="clickhouse/clickhouse-server",
    tag="25.9",
    with_installed_binary=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_old_client_compatible(start_cluster):
    upstream_node.query(
        "DROP TABLE IF EXISTS test_sparse"
    )
    upstream_node.query(
        "CREATE TABLE test_sparse (n Nullable(UInt64)) ENGINE MergeTree ORDER BY () SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 0.1, serialization_info_version = 'with_types', nullable_serialization_version = 'allow_sparse'"
    )
    upstream_node.query(
        "INSERT INTO test_sparse SELECT null FROM numbers(100)",
    )
    old_node.query(
        f"SELECT * FROM remote('{upstream_node.ip_address}', default, test_sparse)",
    )


def test_old_client_compatible_tuple_nullable_sparse(start_cluster):
    upstream_node.query("DROP TABLE IF EXISTS sp_sparse")
    upstream_node.query(
        """
        CREATE TABLE sp_sparse
        (
            id UInt32,
            n Nullable(Int64),
            t Tuple(a Nullable(Int64), b String)
        )
        ENGINE = MergeTree
        ORDER BY id
        SETTINGS nullable_serialization_version = 'allow_sparse'
        """
    )
    upstream_node.query(
        "INSERT INTO sp_sparse SELECT number, if(number = 7, 7, NULL), (if(number = 7, 7, NULL), 'x') FROM numbers(100)"
    )

    assert "Sparse" in upstream_node.query(
        "SELECT DISTINCT dumpColumnStructure(t) FROM sp_sparse"
    )

    assert (
        old_node.query(
            f"SELECT t FROM remote('{upstream_node.ip_address}', default, sp_sparse) WHERE id IN (6, 7) ORDER BY id"
        )
        == "(NULL,'x')\n(7,'x')\n"
    )
    assert (
        old_node.query(
            f"SELECT id, t, t.a FROM remote('{upstream_node.ip_address}', default, sp_sparse) WHERE id IN (6, 7, 8) ORDER BY id"
        )
        == "6\t(NULL,'x')\t\\N\n7\t(7,'x')\t7\n8\t(NULL,'x')\t\\N\n"
    )
    assert (
        old_node.exec_in_container(
            [
                "clickhouse",
                "client",
                "--host",
                upstream_node.ip_address,
                "--query",
                "SELECT t FROM sp_sparse WHERE id IN (6, 7) ORDER BY id",
            ]
        )
        == "(NULL,'x')\n(7,'x')\n"
    )
