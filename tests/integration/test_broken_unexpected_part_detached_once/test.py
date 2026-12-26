import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", with_zookeeper=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_broken_unexpected_part_detached_once(started_cluster):
    """An unexpected part that fails to load is detached as `broken-on-start` and must not be detached again as `ignored`."""
    node.query(
        "CREATE TABLE t (d Date, v UInt64) "
        "ENGINE = ReplicatedMergeTree('/clickhouse/tables/t', 'r1') "
        "PARTITION BY d ORDER BY v SETTINGS min_bytes_for_full_part_storage = 0"
    )
    node.query("INSERT INTO t SELECT '2026-12-15', number FROM numbers(1000)")

    data_path = node.query(
        "SELECT data_paths[1] FROM system.tables WHERE database = 'default' AND name = 't'"
    ).strip()

    node.query("DETACH TABLE t SYNC")
    # Copy the part under a block number Keeper does not know, then break it.
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"cp -a {data_path}20261215_0_0_0 {data_path}20261215_1_1_0 && rm {data_path}20261215_1_1_0/count.txt",
        ],
        privileged=True,
    )
    node.query("ATTACH TABLE t")

    assert (
        node.query(
            "SELECT name, reason, partition_id, min_block_number FROM system.detached_parts WHERE table = 't'"
        )
        == "broken-on-start_20261215_1_1_0\tbroken-on-start\t20261215\t1\n"
    )
    assert node.query("SELECT count() FROM t") == "1000\n"

    node.query(
        "ALTER TABLE t DROP DETACHED PARTITION '20261215'",
        settings={"allow_drop_detached": 1},
    )
    assert (
        node.query("SELECT count() FROM system.detached_parts WHERE table = 't'")
        == "0\n"
    )

    node.query("DROP TABLE t SYNC")
