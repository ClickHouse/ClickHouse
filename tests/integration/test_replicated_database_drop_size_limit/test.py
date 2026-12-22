import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", user_configs=["configs/users.xml"], with_zookeeper=True)
node2 = cluster.add_instance("node2", user_configs=["configs/users.xml"], with_zookeeper=True)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_replicas_drop_what_the_initiator_drops():
    for node in [node1, node2]:
        node.query(f"CREATE DATABASE db ENGINE = Replicated('/clickhouse/databases/db', 'shard1', '{node.name}')")

    node1.query("CREATE TABLE db.mt (x UInt64) ENGINE = MergeTree ORDER BY x")
    node1.query("CREATE TABLE db.rmt (x UInt64) ENGINE = ReplicatedMergeTree ORDER BY x")
    for node in [node1, node2]:
        node.query("INSERT INTO db.mt SELECT number FROM numbers(10000)")
    node1.query("INSERT INTO db.rmt SELECT number FROM numbers(10000)")
    node2.query("SYSTEM SYNC REPLICA db.rmt")

    assert "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT" in node1.query_and_get_error(
        "DROP TABLE db.rmt SETTINGS max_table_size_to_drop = 1000", user="admin"
    )

    node1.query("TRUNCATE TABLE db.mt", user="admin")
    node1.query("DROP TABLE db.rmt", user="admin")

    for node in [node1, node2]:
        assert node.query("SELECT database, name, total_rows FROM system.tables WHERE database LIKE 'db%'") == "db\tmt\t0\n"


def test_other_shards_drop_what_the_initiator_drops():
    node1.query("CREATE DATABASE sh ENGINE = Replicated('/clickhouse/databases/sh', 'shard1', 'node1')")
    node2.query("CREATE DATABASE sh ENGINE = Replicated('/clickhouse/databases/sh', 'shard2', 'node2')")
    node1.query("CREATE TABLE sh.mt (x UInt64) ENGINE = MergeTree ORDER BY x")
    node1.query("CREATE TABLE sh.ts ENGINE = TimeSeries SETTINGS allow_experimental_time_series_table = 1")
    node2.query("INSERT INTO sh.mt SELECT number FROM numbers(10000)")
    node2.query("INSERT INTO sh.ts (metric_name, tags, samples) SELECT concat('m', toString(number)), map('a', 'b'), [(now64(3), toFloat64(number))] FROM numbers(10000)")

    assert "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT" in node2.query_and_get_error("DROP TABLE sh.mt SETTINGS max_table_size_to_drop = 1000")
    node1.query("DROP TABLE sh.mt SETTINGS max_table_size_to_drop = 1000")
    node1.query("TRUNCATE TABLE sh.ts SETTINGS max_table_size_to_drop = 1000")
    assert node2.query("SELECT sum(total_rows) FROM system.tables WHERE database = 'sh' AND name LIKE '.inner%'") == "0\n"
    node1.query("DROP TABLE sh.ts")

    for node in [node1, node2]:
        assert node.query("SELECT count() FROM system.tables WHERE database LIKE 'sh%'") == "0\n"
