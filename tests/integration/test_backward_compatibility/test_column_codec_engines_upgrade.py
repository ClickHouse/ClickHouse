import pytest

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
# Older versions accept column codecs in these engines and ignore them, so an encrypted column is stored unencrypted.
node = cluster.add_instance(
    "node",
    main_configs=["configs/encryption_codecs.xml", "configs/error_log_stripelog.xml"],
    image="clickhouse/clickhouse-server",
    tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
    with_installed_binary=True,
    stay_alive=True,
)
# Since 26.8 a TimeSeries table puts codecs on the columns of the inner tables it generates, also for `File`.
node_ts = cluster.add_instance(
    "node_ts",
    user_configs=["configs/time_series_users.xml"],
    image="clickhouse/clickhouse-server",
    tag="26.11",
    with_installed_binary=True,
    stay_alive=True,
)

ENGINES = {
    "stripelog": "StripeLog",
    "join": "Join(ANY, LEFT, k)",
    "file": "File(TSV)",
    "rocksdb": "EmbeddedRocksDB PRIMARY KEY k",
}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_existing_tables_load_and_refresh(started_cluster):
    for name, engine in ENGINES.items():
        node.query(
            f"CREATE TABLE t_{name} (k UInt64 CODEC(ZSTD(1)), s String CODEC(AES_128_GCM_SIV)) ENGINE = {engine}"
        )
        node.query(
            f"INSERT INTO t_{name} SELECT number, toString(number) FROM numbers(3)"
        )
    node.query("CREATE TABLE t_set (s String CODEC(AES_128_GCM_SIV)) ENGINE = Set")
    node.query("INSERT INTO t_set SELECT toString(number) FROM numbers(3)")
    node.query(
        "CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR "
        "(k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog "
        "AS SELECT number AS k, toString(number) AS s FROM numbers(3)"
    )
    assert_eq_with_retry(node, "SELECT count() FROM rmv", "3")
    assert "CODEC" in node.query("SHOW CREATE TABLE system.error_log")

    node.restart_with_latest_version()

    # The older version created `system.error_log` with fewer columns and with codecs, so it was renamed and re-created.
    assert "CODEC" in node.query("SHOW CREATE TABLE system.error_log_0")
    assert "CODEC" not in node.query("SHOW CREATE TABLE system.error_log")
    node.query_and_get_error("SELECT throwIf(1)")
    node.query("SYSTEM FLUSH LOGS error_log")
    assert (
        node.query(
            "SELECT count() > 0 FROM system.error_log WHERE error = 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'"
        )
        == "1\n"
    )

    for name in ENGINES:
        assert node.query(f"SELECT count(), sum(k) FROM t_{name}") == "3\t3\n"
    assert (
        node.query("SELECT count() FROM numbers(3) WHERE toString(number) IN t_set")
        == "3\n"
    )

    # Every refresh re-creates the inner table of the view from its stored definition.
    node.query("SYSTEM REFRESH VIEW rmv")
    node.query("SYSTEM WAIT VIEW rmv")
    assert node.query("SELECT count() FROM rmv") == "3\n"

    assert "ILLEGAL_COLUMN" in node.query_and_get_error(
        "CREATE TABLE t_new (k UInt64 CODEC(ZSTD(1))) ENGINE = StripeLog"
    )


def test_time_series_file_inner_table_refresh(started_cluster):
    node_ts.query(
        "CREATE TABLE t_ts ENGINE = TimeSeries SETTINGS version = 7, recent_samples_ttl_seconds = 0 "
        "SAMPLES ENGINE = File(TSV)"
    )
    assert (
        node_ts.query(
            "SELECT count() FROM system.columns WHERE database = 'default' "
            "AND table LIKE '.inner%samples%' AND compression_codec != ''"
        )
        != "0\n"
    )
    node_ts.query(
        "CREATE MATERIALIZED VIEW rmv_ts REFRESH EVERY 1 YEAR TO t_ts AS SELECT 'm' AS metric_name, "
        "map('a', 'b') AS tags, [(toDateTime64(1, 3), 1.5)] AS samples"
    )
    node_ts.query("SYSTEM WAIT VIEW rmv_ts")

    node_ts.restart_with_latest_version()

    # A refresh re-creates the inner tables of the TimeSeries table from its stored definition.
    node_ts.query("SYSTEM REFRESH VIEW rmv_ts")
    node_ts.query("SYSTEM WAIT VIEW rmv_ts")
