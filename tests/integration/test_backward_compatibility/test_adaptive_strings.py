import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
writer = cluster.add_instance("writer", with_zookeeper=True)
replica = cluster.add_instance(
    "replica",
    # Keep unrelated system log parts readable after the downgrade.
    main_configs=["configs/default_serialization_info.xml"],
    with_zookeeper=True,
    image="clickhouse/clickhouse-server",
    tag="26.8",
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


def check_replica(rows, *, adaptive, merged=True):
    replica.query("SYSTEM SYNC REPLICA strings")
    assert replica.query(
        "SELECT count(), uniqExact(i), countIf(s != concat('city-', toString(i % 17))) FROM strings"
    ) == f"{rows}\t{rows}\t0\n"
    result = replica.query(
        "SELECT count(), countIf(has(substreams, 's.layout')) FROM system.parts_columns "
        "WHERE database = currentDatabase() AND table = 'strings' AND column = 's' AND active"
    )
    parts, layouts = map(int, result.split())
    if merged:
        assert parts == 1
    assert layouts == (parts if adaptive else 0)


def test_rolling_upgrade(started_cluster):
    # Both versions must be able to read the parts written during the upgrade.
    for node in (writer, replica):
        node.query(f"""
            CREATE TABLE strings (i UInt64, s String)
            ENGINE = ReplicatedMergeTree('/test/adaptive_strings', '{node.name}') ORDER BY i
            SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                index_granularity = 512, serialization_info_version = 'with_types',
                string_serialization_version = 'with_size_stream',
                always_fetch_merged_part = {int(node is replica)}
        """)

    insert = "INSERT INTO strings SELECT number, concat('city-', toString(number % 17)) FROM numbers"
    replica.query(f"{insert}(2048)")
    writer.query("SYSTEM SYNC REPLICA strings")
    writer.query(f"{insert}(2048, 2048)")
    check_replica(4096, adaptive=False, merged=False)

    # The upgraded replica fetches the merged part with a dictionary spanning several marks.
    replica.restart_with_latest_version()
    writer.query("ALTER TABLE strings MODIFY SETTING string_serialization_version = 'adaptive'")
    writer.query(f"{insert}(4096, 2048)")
    writer.query("OPTIMIZE TABLE strings FINAL SETTINGS optimize_skip_merged_partitions = 0")
    check_replica(6144, adaptive=True)

    # Changing the setting affects new writes. Rewrite the existing part before downgrading.
    writer.query("ALTER TABLE strings MODIFY SETTING string_serialization_version = 'with_size_stream'")
    writer.query("OPTIMIZE TABLE strings FINAL SETTINGS optimize_skip_merged_partitions = 0")
    check_replica(6144, adaptive=False)
    replica.restart_with_original_version()
    check_replica(6144, adaptive=False)

    for node in (replica, writer):
        node.query("DROP TABLE strings SYNC")
