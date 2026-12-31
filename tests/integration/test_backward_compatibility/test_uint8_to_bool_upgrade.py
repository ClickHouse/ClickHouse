import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# In 26.10 `ALTER` from `UInt8` to `Bool` changes only the metadata, also for key columns, version columns and columns of projections.
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    tag="26.10",
    with_installed_binary=True,
    stay_alive=True,
)

SETTINGS = "SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_parts_with_uint8_after_upgrade(started_cluster):
    node.query(
        f"""
        CREATE TABLE ver (k UInt32, b UInt8, p String) ENGINE = ReplacingMergeTree(b) ORDER BY k {SETTINGS};
        CREATE TABLE key (id UInt32, b UInt8) ENGINE = MergeTree ORDER BY (b, id) {SETTINGS};
        CREATE TABLE proj (id UInt32, b UInt8, PROJECTION s (SELECT sum(b)), PROJECTION o (SELECT id, b ORDER BY b, id))
            ENGINE = MergeTree ORDER BY id {SETTINGS};
        CREATE TABLE plain (id UInt32, b UInt8) ENGINE = MergeTree ORDER BY id {SETTINGS};
        """
    )
    for table in ("ver", "key", "proj", "plain"):
        node.query(f"SYSTEM STOP MERGES {table}")
    node.query("INSERT INTO ver VALUES (1, 2, 'new')")
    node.query("INSERT INTO ver VALUES (1, 1, 'old')")
    for table in ("key", "proj", "plain"):
        node.query(f"INSERT INTO {table} VALUES (100, 1), (1, 2), (2, 255)")
    for table in ("ver", "key", "proj", "plain"):
        node.query(f"ALTER TABLE {table} MODIFY COLUMN b Bool")
    assert node.query("SELECT count() FROM system.mutations") == "0\n"

    node.restart_with_latest_version()

    def check():
        assert node.query("SELECT p FROM ver FINAL") == "new\n"
        for in_order in (0, 1):
            query = f"SELECT id FROM key ORDER BY b, id LIMIT 1 SETTINGS optimize_read_in_order = {in_order}"
            assert node.query(query) == "100\n"
        for use_projections in (0, 1):
            settings = {
                "optimize_use_projections": use_projections,
                "force_optimize_projection": use_projections,
            }
            assert node.query("SELECT sum(b) FROM proj", settings=settings) == "258\n"
            assert node.query("SELECT id FROM proj ORDER BY b, id LIMIT 1", settings=settings) == "100\n"
        assert node.query("SELECT count() FROM plain WHERE b = true AND toUInt8(b) = 1") == "3\n"

    check()

    # The mutation that builds the projection from the converted values stores them in the column too.
    node.query("ALTER TABLE plain ADD PROJECTION s (SELECT sum(b))")
    node.query("ALTER TABLE plain MATERIALIZE PROJECTION s SETTINGS mutations_sync = 2")
    for use_projections in (0, 1):
        settings = {
            "optimize_use_projections": use_projections,
            "force_optimize_projection": use_projections,
        }
        assert node.query("SELECT sum(b) FROM plain", settings=settings) == "3\n"

    for table in ("ver", "key", "proj", "plain"):
        node.query(f"OPTIMIZE TABLE {table} FINAL")
    assert node.query("SELECT p FROM ver") == "new\n"
    check()
