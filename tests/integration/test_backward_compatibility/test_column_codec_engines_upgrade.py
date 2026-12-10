import pytest

from helpers.cluster import CLICKHOUSE_CI_MIN_TESTED_VERSION, ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
# Older versions accept column codecs in these engines and ignore them, so an encrypted column is stored unencrypted.
node = cluster.add_instance(
    "node",
    main_configs=["configs/encryption_codecs.xml"],
    image="clickhouse/clickhouse-server",
    tag=CLICKHOUSE_CI_MIN_TESTED_VERSION,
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

    node.restart_with_latest_version()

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
