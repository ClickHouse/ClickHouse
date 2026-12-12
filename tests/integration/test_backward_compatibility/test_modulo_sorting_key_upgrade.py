from pathlib import Path

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    with_zookeeper=False,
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

    node.restart_with_latest_version(callback_onstop=enable_legacy_sorting_keys)

    assert node.query(point_read) == "1\n"
    assert node.query(sample_read) == "21\n"
    assert (
        node.query("SELECT count() FROM old_parts WHERE value % 4000000000 = -1")
        == "1\n"
    )

    node.query(f"ALTER TABLE old_parts MODIFY SETTING {LEGACY_SETTING} = 1")
    Path(node.config_d_dir, LEGACY_CONFIG).unlink()
    node.restart_clickhouse()
    assert node.query(point_read) == "1\n"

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
