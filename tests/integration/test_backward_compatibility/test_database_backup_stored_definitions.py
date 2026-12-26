import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/backups.xml"],
    image="clickhouse/clickhouse-server",
    tag="26.9",
    stay_alive=True,
    with_installed_binary=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_backup_database_reads_stored_definitions(start_cluster):
    # Older versions allowed `SimpleAggregateFunction` inside `Nullable` and `LowCardinality`.
    node.query(
        "CREATE TABLE t (k UInt64, v Nullable(SimpleAggregateFunction(min, UInt64)), "
        "s LowCardinality(SimpleAggregateFunction(any, String))) ENGINE = MergeTree ORDER BY k"
    )
    node.query("INSERT INTO t VALUES (1, 5, 'a')")
    node.query("BACKUP TABLE t TO File('/var/lib/clickhouse/backups/t')")
    node.restart_with_latest_version()

    node.query("CREATE DATABASE bk ENGINE = Backup('default', File('/var/lib/clickhouse/backups/t'))")
    assert node.query("SELECT * FROM bk.t") == "1\t5\ta\n"
    assert (
        node.query("SELECT name, type FROM system.columns WHERE database = 'bk' AND table = 't' ORDER BY name")
        == "k\tUInt64\n"
        "s\tSimpleAggregateFunction(any, LowCardinality(String))\n"
        "v\tSimpleAggregateFunction(min, Nullable(UInt64))\n"
    )
