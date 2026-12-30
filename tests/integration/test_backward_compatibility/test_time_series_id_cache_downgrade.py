import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
# 26.12 knows TimeSeries versions through 13 and can attach newer definitions for inspection and removal.
# The plain 26.12 image has no shell, which the entrypoint of the test needs.
node = cluster.add_instance(
    "node",
    image="clickhouse/clickhouse-server",
    tag="26.12-ubuntu",
    with_installed_binary=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_time_series_id_cache_downgrade(started_cluster):
    node.restart_with_latest_version()
    node.query("CREATE DATABASE rollback")
    node.query(
        "CREATE TABLE rollback.ts ENGINE = TimeSeries SETTINGS version = 17",
        settings={"enable_time_series_table": 1},
    )
    node.query(
        "ALTER TABLE rollback.ts MODIFY SETTING series_id_cache_size_bytes = 1048576"
    )

    node.restart_with_original_version()

    definition = node.query("SHOW CREATE TABLE rollback.ts")
    assert "version = 17" in definition
    assert "series_id_cache_size_bytes = 1048576" in definition
    assert "INCOMPATIBLE_SCHEMA" in node.query_and_get_error(
        "SELECT * FROM rollback.ts"
    )
    node.query("DROP TABLE rollback.ts SYNC")
    # The inner tables must be gone too.
    assert (
        node.query("SELECT count() FROM system.tables WHERE database = 'rollback'")
        == "0\n"
    )
    node.query("DROP DATABASE rollback SYNC")
