import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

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


def test_stored_nullable_simple_aggregate_function_in_definitions(start_cluster):
    # Older versions allowed `SimpleAggregateFunction` inside `Nullable` and `LowCardinality`.
    node.query(
        "CREATE DICTIONARY dict (k Nullable(SimpleAggregateFunction(any, String)), s Nullable(SimpleAggregateFunction(min, Date)), e Date, "
        "v Nullable(SimpleAggregateFunction(sum, UInt64))) PRIMARY KEY k SOURCE(NULL()) LIFETIME(0) "
        "LAYOUT(COMPLEX_KEY_RANGE_HASHED()) RANGE(MIN s MAX e)"
    )
    assert node.query("SELECT dictGet('dict', 'v', tuple('a'), toDate('2024-06-01'))") == "\\N\n"
    # A `TimeSeries` table keeps the types of its inner tables in its own definition, which is also in its backup.
    time_series = {"allow_experimental_time_series_table": 1}
    inner_columns = (
        "x Nullable(SimpleAggregateFunction(sum, UInt64)), y SimpleAggregateFunction(sum, UInt64) NULL, "
        "z SimpleAggregateFunction(sum, UInt64) DEFAULT NULL, w LowCardinality(SimpleAggregateFunction(any, String)) DEFAULT NULL"
    )
    node.query(
        f"CREATE TABLE ts ENGINE = TimeSeries SAMPLES INNER COLUMNS ({inner_columns}) TAGS INNER COLUMNS ({inner_columns})",
        settings=time_series,
    )
    node.query("INSERT INTO ts (metric_name, tags, samples) VALUES ('m', {'a': 'b'}, [(1, 2.)])", settings=time_series)
    node.query("BACKUP TABLE ts TO File('/var/lib/clickhouse/backups/ts')")
    # A table of version 9 or earlier keeps the type of `id` in the `id_type` setting.
    node.query(
        "CREATE TABLE ts_id ENGINE = TimeSeries SETTINGS id_type = 'LowCardinality(SimpleAggregateFunction(any, String))', "
        "id_generator = 'toString(sipHash64(metric_name, all_tags))'",
        settings=time_series,
    )
    node.query("INSERT INTO ts_id (metric_name, tags, samples) VALUES ('m', {'a': 'b'}, [(1, 2.)])", settings=time_series)
    node.restart_with_latest_version()
    # A query waits for a `TimeSeries` table to load, but not for its inner tables.
    assert_eq_with_retry(node, "SELECT metric_name, samples[1].2 FROM ts_id", "m\t2")
    assert (
        node.query("SELECT dictGet('dict', 'v', tuple('a'), toDate('2024-06-01')) AS x, toTypeName(x)")
        == "\\N\tSimpleAggregateFunction(sum, Nullable(UInt64))\n"
    )
    assert_eq_with_retry(node, "SELECT metric_name, samples[1].2 FROM ts", "m\t2")
    node.query("CREATE TABLE ts_copy AS ts", settings=time_series)
    node.query("RESTORE TABLE ts AS ts_restored FROM File('/var/lib/clickhouse/backups/ts')", settings=time_series)
    assert node.query("SELECT metric_name, samples[1].2 FROM ts_restored") == "m\t2\n"
    assert (
        node.query(
            "SELECT DISTINCT type FROM system.columns WHERE database = 'default' AND table LIKE '.inner_id.%' AND name IN ('x', 'y', 'z')"
        )
        == "SimpleAggregateFunction(sum, Nullable(UInt64))\n"
    )
    assert (
        node.query(
            "SELECT DISTINCT type FROM system.columns WHERE database = 'default' AND table LIKE '.inner_id.%' AND name = 'w'"
        )
        == "SimpleAggregateFunction(any, LowCardinality(Nullable(String)))\n"
    )

    # `SHOW CREATE` spells the types as they are read, so that its output creates the same definition.
    def create_from_show_create(kind, name, settings=None):
        create = node.query(f"SHOW CREATE {kind} {name} FORMAT TSVRaw")
        for spelling in [
            "Nullable(SimpleAggregateFunction",
            "LowCardinality(SimpleAggregateFunction",
            "SimpleAggregateFunction(sum, UInt64) NULL",
        ]:
            assert spelling not in create, create
        copy = create.replace(f"CREATE {kind} default.{name}\n", f"CREATE {kind} default.{name}_shown\n", 1)
        assert copy != create
        node.query(copy, settings={**time_series, **(settings or {})})

    def describe(table):
        return node.query(f"DESCRIBE TABLE {table}", settings=time_series)

    create_from_show_create("DICTIONARY", "dict")
    assert describe("dict_shown") == describe("dict")
    create_from_show_create("TABLE", "ts")
    for table in ["{}", "timeSeriesData({})", "timeSeriesTags({})"]:
        assert describe(table.format("ts_shown")) == describe(table.format("ts"))
    # `id`, a key column of the inner tables, is read as a `SimpleAggregateFunction`, which a new key accepts only with this setting.
    create_from_show_create("TABLE", "ts_id", {"allow_suspicious_primary_key": 1})
    for table in ["{}", "timeSeriesData({})", "timeSeriesTags({})"]:
        assert describe(table.format("ts_id_shown")) == describe(table.format("ts_id"))
    id_rows = [line for line in describe("timeSeriesTags(ts_id_shown)").splitlines() if line.startswith("id\t")]
    assert [row.split("\t")[1] for row in id_rows] == ["SimpleAggregateFunction(any, LowCardinality(String))"]
