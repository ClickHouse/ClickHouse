import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# 26.2 stores these projection keys under other names: `a` for `if(1, a, b)` and `tuple(a, b)` for the tuple.
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    tag="26.2",
    with_installed_binary=True,
    stay_alive=True,
)

KEYS = {"t_if": "if(1, a, b)", "t_tuple": "(a, b)"}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_read_does_not_need_changed_key(started_cluster):
    for table, key in KEYS.items():
        node.query(
            f"CREATE TABLE {table} (a UInt8, b UInt64, c UInt8, "
            f"PROJECTION p (SELECT {key} AS k, c, count() GROUP BY k, c)) "
            "ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1"
        )
        node.query(f"INSERT INTO {table} VALUES (1, 10, 1), (1, 10, 2), (2, 20, 1)")

    node.restart_with_latest_version()

    for table in KEYS:
        # the query reads only columns that the old projection part has, but the primary index of that part has another key
        query = f"SELECT c, count() FROM {table} WHERE c = 1 GROUP BY c"
        assert node.query(query, settings={"optimize_read_in_order": 0}) == "1\t2\n"

        node.query(f"OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 1")
        assert node.query(query, settings={"force_optimize_projection": 1}) == "1\t2\n"
