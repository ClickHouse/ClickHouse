from pathlib import Path

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    with_zookeeper=False,
    main_configs=["configs/backups.xml"],
    image="clickhouse/clickhouse-server",
    # 26.8 is the last release series before mixed-sign modulo changed.
    tag="26.8.11.7",
    with_installed_binary=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield
    finally:
        cluster.shutdown()


LEGACY_CONFIG = "modulo_sorting_keys.xml"
LEGACY_SETTING = "use_pre_26_9_modulo_for_sorting_key"


def enable_legacy_sorting_keys(instance):
    # Bugfix Validation runs this test against master too. Let the old server
    # upgrade without the unknown setting so the read exposes the regression.
    support = instance.exec_in_container(
        [
            "/usr/share/clickhouse_fresh",
            "local",
            "--tmp",
            "--query",
            f"SELECT count() FROM system.merge_tree_settings WHERE name = '{LEGACY_SETTING}'",
        ]
    )
    if support.strip() == "1":
        Path(instance.config_d_dir, LEGACY_CONFIG).write_text(
            f"<clickhouse><merge_tree><{LEGACY_SETTING}>1</{LEGACY_SETTING}>"
            "</merge_tree></clickhouse>\n"
        )


def test_mixed_sign_modulo_sorting_key_after_upgrade(started_cluster):
    node.query(
        "CREATE TABLE old_parts (value Int32) ENGINE = MergeTree "
        "ORDER BY (value % 4000000000, toUInt32(value % 4000000000)) "
        "SAMPLE BY toUInt32(value % 4000000000) SETTINGS index_granularity = 1"
    )
    node.query("INSERT INTO old_parts SELECT number - 10 FROM numbers(21)")

    point_read = "SELECT count() FROM old_parts WHERE value = -1"
    sample_read = "SELECT count() FROM old_parts SAMPLE 1/2"
    assert node.query(point_read) == "1\n"
    assert node.query(sample_read) == "21\n"

    # The old engine definition has no explicit mode. The legacy modulo result
    # gives scale 5, whereas the current result converts to an invalid scale of 255.
    node.query("CREATE TABLE mv_src (n UInt8) ENGINE = MergeTree ORDER BY n")
    node.query(
        "CREATE MATERIALIZED VIEW old_mv (n UInt8) ENGINE = MergeTree "
        "PRIMARY KEY toDecimal32(n, toUInt8(modulo(toInt32(-1), toUInt32(10)))) "
        "AS SELECT n FROM mv_src"
    )
    node.query("INSERT INTO mv_src VALUES (1)")

    node.restart_with_latest_version(callback_onstop=enable_legacy_sorting_keys)

    assert node.query(point_read) == "1\n"
    assert node.query(sample_read) == "21\n"
    assert (
        node.query("SELECT count() FROM old_parts WHERE value % 4000000000 = -1")
        == "1\n"
    )

    node.query(f"ALTER TABLE old_parts MODIFY SETTING {LEGACY_SETTING} = 1")
    # This instance has a single view with an inner table.
    [inner] = node.query(
        "SELECT name FROM system.tables WHERE database = 'default' "
        "AND startsWith(name, '.inner_id.')"
    ).splitlines()
    node.query(f"ALTER TABLE `{inner}` MODIFY SETTING {LEGACY_SETTING} = 1")
    Path(node.config_d_dir, LEGACY_CONFIG).unlink()
    node.restart_clickhouse()
    assert node.query(point_read) == "1\n"

    assert node.query("SELECT n FROM old_mv") == "1\n"
    node.query("ALTER TABLE old_mv MODIFY COMMENT 'migrated'")
    node.query("INSERT INTO mv_src VALUES (2)")
    assert node.query("SELECT n FROM old_mv ORDER BY n") == "1\n2\n"
    keys = node.query(
        "SELECT primary_key FROM system.tables WHERE database = 'default' "
        f"AND name IN ('old_mv', '{inner}')"
    ).splitlines()
    assert len(keys) == 2 and keys[0] == keys[1] and "moduloPre2609" in keys[0]

    backup = "File('/var/lib/clickhouse/backups/old_mv')"
    node.query(f"BACKUP TABLE old_mv TO {backup}")
    node.query(f"RESTORE TABLE old_mv AS restored_mv FROM {backup}")
    assert node.query("SELECT n FROM restored_mv ORDER BY n") == "1\n2\n"

    node.query("INSERT INTO old_parts VALUES (-1)")
    node.query(
        "OPTIMIZE TABLE old_parts FINAL "
        "SETTINGS optimize_skip_merged_partitions = 0, optimize_throw_if_noop = 1"
    )
    assert node.query(point_read) == "2\n"
    assert node.query(sample_read) == "22\n"
    marks = [
        int(mark)
        for mark in node.query(
            "SELECT `moduloPre2609(value, 4000000000)` "
            "FROM mergeTreeIndex('default', 'old_parts') "
            "ORDER BY part_name, mark_number"
        ).splitlines()
    ]
    assert marks == sorted(marks)
    assert set(marks) == set(range(11)) | set(range(294967286, 294967296))

    node.query(
        "CREATE TABLE explicit_mode (value Int32) ENGINE = MergeTree "
        f"ORDER BY value % 4000000000 SETTINGS {LEGACY_SETTING} = 0, "
        f"{LEGACY_SETTING} = 1"
    )
    assert node.query("SHOW CREATE TABLE explicit_mode").count(LEGACY_SETTING) == 1
    node.query("INSERT INTO explicit_mode VALUES (-1)")
    assert (
        node.query(
            "SELECT min(`moduloPre2609(value, 4000000000)`) "
            "FROM mergeTreeIndex('default', 'explicit_mode')"
        )
        == "294967295\n"
    )
