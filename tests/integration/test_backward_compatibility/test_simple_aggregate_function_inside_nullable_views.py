import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    # The image without a suffix has no shell since 26.12.
    tag="26.12-ubuntu",
    stay_alive=True,
    with_installed_binary=True,
)

STATES = (
    "SELECT number AS k, minSimpleStateIfState(toNullable(toInt64(50)), toUInt8(number = 1)) AS s "
    "FROM numbers(1, 2) GROUP BY k"
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def refresh(view):
    node.query(f"SYSTEM REFRESH VIEW {view}")
    node.query(f"SYSTEM WAIT VIEW {view}")


def column_type(table, column):
    return node.query(f"SELECT toTypeName({column}) FROM {table} LIMIT 1").strip()


def test_views_over_simple_aggregate_function(start_cluster):
    # In 26.12 these expressions return `Nullable(SimpleAggregateFunction(...))`.
    node.query(
        """
        CREATE TABLE src (k UInt64, c UInt8, x Nullable(Int64), m SimpleAggregateFunction(sum, UInt64)) ENGINE = MergeTree ORDER BY k;
        CREATE TABLE dim (k UInt64, d SimpleAggregateFunction(sum, UInt64)) ENGINE = MergeTree ORDER BY k;
        INSERT INTO dim VALUES (1, 100);

        CREATE TABLE min_to (k UInt64, mn SimpleAggregateFunction(min, Nullable(Int64))) ENGINE = AggregatingMergeTree ORDER BY k;
        CREATE MATERIALIZED VIEW mv_to TO min_to AS SELECT k, minSimpleStateIf(x, c) AS mn FROM src GROUP BY k;
        CREATE MATERIALIZED VIEW mv_own ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, minSimpleStateIf(x, c) AS mn FROM src GROUP BY k;
        CREATE MATERIALIZED VIEW mv_null_if ENGINE = MergeTree ORDER BY k AS SELECT k, nullIf(m, 0) AS y FROM src;
        CREATE MATERIALIZED VIEW mv_or_null ENGINE = MergeTree ORDER BY k AS SELECT k, maxOrNull(m) AS y, maxOrNullIf(m, m > 0) AS z FROM src GROUP BY k;
        CREATE MATERIALIZED VIEW mv_join ENGINE = MergeTree ORDER BY k AS
            SELECT l.k AS k, r.d AS y FROM src AS l LEFT JOIN dim AS r ON l.k = r.k SETTINGS join_use_nulls = 1;
        INSERT INTO src VALUES (1, 1, 50, 5);

        CREATE MATERIALIZED VIEW r_append REFRESH AFTER 1 YEAR APPEND TO src AS
            SELECT k + 10 AS k, toUInt8(1) AS c, toInt64(nullIf(m, 0)) AS x, m FROM src WHERE src.k IN (2, 3);
        CREATE MATERIALIZED VIEW r_read REFRESH AFTER 1 YEAR ENGINE = MergeTree ORDER BY k AS
            SELECT k, minSimpleStateIf(x, c) AS mn, maxOrNull(m) AS mx FROM src GROUP BY k;

        CREATE TABLE defs
        (
            k UInt64,
            m SimpleAggregateFunction(sum, UInt64),
            d DateTime DEFAULT toDateTime('2000-01-01 00:00:00'),
            x Nullable(UInt64) MATERIALIZED nullIf(m, 0),
            INDEX i nullIf(m, 0) TYPE minmax,
            PROJECTION p (SELECT nullIf(m, 0) AS n, count() GROUP BY n)
        )
        ENGINE = MergeTree ORDER BY k TTL d DELETE WHERE nullIf(m, 0) = 7;
        INSERT INTO defs (k, m) VALUES (1, 0), (2, 5);
        CREATE TABLE j (k UInt64, m SimpleAggregateFunction(sum, UInt64)) ENGINE = Join(ANY, LEFT, k) SETTINGS join_use_nulls = 1;
        INSERT INTO j VALUES (1, 5);

        CREATE TABLE any_state (s AggregateFunction(anyOrNull, SimpleAggregateFunction(sum, UInt64))) ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO any_state SELECT anyOrNullState(m) FROM src;
        CREATE TABLE states (k UInt64, s AggregateFunction(minSimpleStateIf, Nullable(Int64), UInt8)) ENGINE = MergeTree ORDER BY k;
        """
    )
    node.query(f"INSERT INTO states {STATES}")
    assert_eq_with_retry(node, "SELECT count() FROM system.view_refreshes WHERE last_success_time IS NULL", "0")

    node.restart_with_latest_version()

    node.query("INSERT INTO src VALUES (1, 1, NULL, 0), (1, 0, 7, 0), (2, 1, 7, 3), (3, 0, 9, 0)")
    refresh("r_append")
    refresh("r_read")
    assert (
        node.query("SELECT * FROM src ORDER BY ALL")
        == "1\t0\t7\t0\n1\t1\t50\t5\n1\t1\t\\N\t0\n2\t1\t7\t3\n3\t0\t9\t0\n12\t1\t3\t3\n13\t1\t\\N\t0\n"
    )

    # The stored minimum of 50 survives a later block without values.
    minimums = "1\t50\n2\t7\n3\t\\N\n12\t3\n13\t\\N\n"
    for table in ["min_to", "mv_own", "r_read"]:
        assert node.query(f"SELECT k, min(mn) FROM {table} GROUP BY k ORDER BY k") == minimums, table
        assert column_type(table, "mn") == "SimpleAggregateFunction(min, Nullable(Int64))", table
    assert node.query("SELECT k, mx FROM r_read ORDER BY k") == "1\t5\n2\t3\n3\t0\n12\t3\n13\t0\n"

    assert (
        node.query("SELECT k, y FROM mv_null_if ORDER BY ALL")
        == "1\t5\n1\t\\N\n1\t\\N\n2\t3\n3\t\\N\n12\t3\n13\t\\N\n"
    )
    assert (
        node.query("SELECT k, y, z FROM mv_or_null ORDER BY ALL")
        == "1\t0\t\\N\n1\t5\t5\n2\t3\t3\n3\t0\t\\N\n12\t3\t3\n13\t0\t\\N\n"
    )
    assert (
        node.query("SELECT k, y FROM mv_join ORDER BY ALL")
        == "1\t100\n1\t100\n1\t100\n2\t\\N\n3\t\\N\n12\t\\N\n13\t\\N\n"
    )

    by_projection = "SELECT nullIf(m, 0) AS n, count() FROM defs GROUP BY n ORDER BY n SETTINGS force_optimize_projection = 1"
    assert node.query(by_projection) == "5\t1\n\\N\t1\n"
    node.query("INSERT INTO defs (k, m) VALUES (3, 5), (4, 7)")
    node.query("OPTIMIZE TABLE defs FINAL")
    assert node.query("SELECT k, m, x FROM defs ORDER BY k") == "1\t0\t\\N\n2\t5\t5\n3\t5\t5\n"
    assert node.query("SELECT k FROM defs WHERE nullIf(m, 0) = 5 ORDER BY k SETTINGS force_data_skipping_indices = 'i'") == "2\n3\n"
    assert node.query(by_projection) == "5\t2\n\\N\t1\n"
    assert node.query("SELECT joinGet(j, 'm', toUInt64(1)), joinGet(j, 'm', toUInt64(2))") == "5\t\\N\n"

    assert node.query("SELECT anyOrNullMerge(s) FROM any_state") == "5\n"
    assert node.query("SELECT k, minSimpleStateIfMerge(s) FROM states GROUP BY k ORDER BY k") == "1\t50\n2\t\\N\n"
    assert (
        node.query("SELECT k, hex(s) FROM states ORDER BY k")
        == node.query(f"SELECT k, hex(s) FROM ({STATES}) ORDER BY k")
        == "1\t01013200000000000000\n2\t00\n"
    )
