import pytest

from helpers.cluster import ClickHouseCluster
from helpers.database_disk import replace_text_in_metadata, get_database_disk_name

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", stay_alive=True)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_attach_substr(started_cluster):
    # Initialize
    node.query("DROP TABLE IF EXISTS default.file")
    node.query(
        "CREATE TABLE default.file(`s` String, `n` UInt8) ENGINE = MergeTree PARTITION BY substring(s, 1, 2) ORDER BY n "
    )

    # Detach table file
    node.query("DETACH TABLE file")

    metadata_path = node.query(
        "SELECT metadata_path FROM system.detached_tables WHERE database='default' AND table='file'"
    ).strip()

    # Replace substring to substr
    replace_text_in_metadata(node, metadata_path, "substring", "substr")

    # Clear filesystem cache to avoid caching issues
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")

    # Attach table file
    node.query("ATTACH TABLE file")


def test_attach_substr_restart(started_cluster):
    # Initialize
    node.query("DROP TABLE IF EXISTS default.file SYNC")
    node.query(
        "CREATE TABLE default.file(`s` String, `n` UInt8) ENGINE = MergeTree PARTITION BY substring(s, 1, 2) ORDER BY n "
    )

    metadata_path = node.query(
        "SELECT metadata_path FROM system.tables WHERE database='default' AND table='file'"
    ).strip()

    # Replace substring to substr
    replace_text_in_metadata(node, metadata_path, "substring", "substr")

    # Clear filesystem cache to avoid caching issues
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")

    # Restart clickhouse
    node.restart_clickhouse(kill=True)


def test_attach_set_index_with_constants(started_cluster):
    # Such an index cannot be created, but a definition stored by an older version can have it.
    node.query("DROP TABLE IF EXISTS default.set_index SYNC")
    node.query(
        """
        CREATE TABLE default.set_index
        (
            x UInt32,
            d UInt32,
            INDEX i (d, materialize(nan), materialize(NULL)) TYPE set(0) GRANULARITY 1
        )
        ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 100
        """
    )
    insert = "INSERT INTO default.set_index SELECT number, intDiv(number, 100) FROM numbers(1000)"
    node.query(insert)

    node.query("DETACH TABLE default.set_index")

    metadata_path = node.query(
        "SELECT metadata_path FROM system.detached_tables WHERE database='default' AND table='set_index'"
    ).strip()

    replace_text_in_metadata(node, metadata_path, "materialize", "")

    # Clear filesystem cache to avoid caching issues
    db_disk_name = get_database_disk_name(node)
    if db_disk_name != "default":
        node.query(f"SYSTEM CLEAR DISK METADATA CACHE {db_disk_name}")

    node.query("ATTACH TABLE default.set_index")
    assert "materialize" not in node.query("SHOW CREATE TABLE default.set_index")

    def check(expected):
        for bulk in (0, 1):
            assert node.query(
                "SELECT count() FROM default.set_index WHERE d = 3 SETTINGS "
                f"force_data_skipping_indices = 'i', secondary_indices_enable_bulk_filtering = {bulk}"
            ) == f"{expected}\n"

    check(100)
    node.query(insert)
    node.query("OPTIMIZE TABLE default.set_index FINAL")
    check(200)
    node.query("DROP TABLE default.set_index SYNC")
