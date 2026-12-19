import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Projection parts written by 26.2 differ from the ones written now:
# - 26.2 stores these projection keys under other names: `a` for `if(1, a, b)` and `tuple(a, b)` for the tuple;
# - 26.2 keeps the states of an aggregate projection when `MODIFY COLUMN` makes a column non-nullable, and it does not
#   record in a projection part which columns were non-nullable when the states were computed.
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    tag="26.2",
    with_installed_binary=True,
    stay_alive=True,
)

KEYS = {"t_if": "if(1, a, b)", "t_tuple": "(a, b)"}


@pytest.fixture(scope="module")
def upgraded_node():
    try:
        cluster.start()

        for table, key in KEYS.items():
            node.query(
                f"CREATE TABLE {table} (a UInt8, b UInt64, c UInt8, "
                f"PROJECTION p (SELECT {key} AS k, c, count() GROUP BY k, c)) "
                "ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1"
            )
            node.query(f"INSERT INTO {table} VALUES (1, 10, 1), (1, 10, 2), (2, 20, 1)")

        # the states of `p` count one NULL, and they stay after `x` becomes non-nullable and after a merge
        node.query(
            "CREATE TABLE t_null_check (id UInt64, x Nullable(UInt8), "
            "PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)))) "
            "ENGINE = MergeTree ORDER BY id"
        )
        node.query("INSERT INTO t_null_check VALUES (1, NULL), (2, 1)")
        node.query(
            "ALTER TABLE t_null_check MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 2"
        )
        node.query("INSERT INTO t_null_check VALUES (3, 7)")
        node.query(
            "OPTIMIZE TABLE t_null_check FINAL SETTINGS optimize_throw_if_noop = 1"
        )

        node.restart_with_latest_version()
        yield node
    finally:
        cluster.shutdown()


def test_read_does_not_need_changed_key(upgraded_node):
    for table in KEYS:
        # the query reads only columns that the old projection part has, but the primary index of that part has another key
        query = f"SELECT c, count() FROM {table} WHERE c = 1 GROUP BY c"
        assert node.query(query, settings={"optimize_read_in_order": 0}) == "1\t2\n"

        node.query(f"OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 1")
        assert node.query(query, settings={"force_optimize_projection": 1}) == "1\t2\n"


def test_null_check_states_of_old_version_are_not_used(upgraded_node):
    # `isNull(x)` is folded into a constant now, and the projection matches it by the constant
    query = "SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM t_null_check"
    assert node.query(query, settings={"optimize_use_projections": 0}) == "0\t3\n"

    # the old projection part does not record that its states were computed from a non-nullable `x`
    assert node.query(query, settings={"prefer_optimize_projection": 1}) == "0\t3\n"
    assert "PROJECTION_NOT_USED" in node.query_and_get_error(
        query, settings={"force_optimize_projection": 1}
    )

    # a merge rebuilds such a projection part instead of merging its states
    node.query(
        "OPTIMIZE TABLE t_null_check FINAL SETTINGS optimize_throw_if_noop = 1"
    )
    assert node.query(query, settings={"force_optimize_projection": 1}) == "0\t3\n"
