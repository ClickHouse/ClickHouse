"""A TimeSeries table created by 26.8 stays readable by 26.8 after ALTER, RESTORE and RENAME on the current version:
its definition is stored without `version`, as 26.8 wrote it."""

import re
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
# 26.8 is the last release before the `version` setting of TimeSeries tables.
node = cluster.add_instance(
    "node",
    main_configs=["configs/backups.xml"],
    with_zookeeper=True,
    image="clickhouse/clickhouse-server",
    tag="26.8",
    stay_alive=True,
    with_installed_binary=True,
)

TABLES = [
    "default.ts_comment",
    "default.ts_modify",
    "default.ts_reset",
    "default.ts_restored",
    "repl.ts",
    "ord.ts_renamed",
]


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_on_old_version(query):
    # Over HTTP: the current client sends the setting by its new name, which 26.8 doesn't know.
    node.http_query(
        query, method="POST", params={"allow_experimental_time_series_table": 1}
    )


def check_definition(text):
    assert re.search(r"\bversion\s*=", text) is None, text
    assert "METRIC FAMILIES" not in text, text


def stored_definition(table):
    database, name = table.split(".")
    path = node.query(
        f"SELECT metadata_path FROM system.tables WHERE database = '{database}' AND name = '{name}'"
    ).strip()
    return node.exec_in_container(["cat", f"/var/lib/clickhouse/{path}"])


def test_time_series_table_readable_after_downgrade(start_cluster):
    node.query(
        "CREATE DATABASE repl ENGINE = Replicated('/clickhouse/databases/repl', 'shard1', 'replica1')"
    )
    node.query(
        "CREATE DATABASE ord ENGINE = Ordinary",
        settings={"allow_deprecated_database_ordinary": 1},
    )
    for table in ["default.ts_comment", "default.ts_modify", "default.ts_backup", "repl.ts", "ord.ts"]:
        create_on_old_version(f"CREATE TABLE {table} ENGINE = TimeSeries")
    create_on_old_version(
        "CREATE TABLE default.ts_reset ENGINE = TimeSeries SETTINGS filter_by_min_time_and_max_time = 0"
    )
    backup = f"File('/var/lib/clickhouse/backups/ts_{uuid.uuid4().hex}')"
    node.query(f"BACKUP TABLE default.ts_backup TO {backup}")

    node.restart_with_latest_version()

    node.query("ALTER TABLE default.ts_comment MODIFY COMMENT 'c'")
    node.query("ALTER TABLE default.ts_modify MODIFY SETTING filter_by_min_time_and_max_time = 0")
    node.query("ALTER TABLE default.ts_reset RESET SETTING filter_by_min_time_and_max_time")
    node.query("ALTER TABLE repl.ts MODIFY COMMENT 'c'")
    node.query("RENAME TABLE ord.ts TO ord.ts_renamed")
    node.query(
        f"RESTORE TABLE default.ts_backup AS default.ts_restored FROM {backup}",
        settings={"enable_time_series_table": 1},
    )

    for table in TABLES:
        check_definition(stored_definition(table))
    check_definition(
        node.query(
            "SELECT value FROM system.zookeeper WHERE path = '/clickhouse/databases/repl/metadata' AND name = 'ts'"
        )
    )

    node.restart_with_original_version()

    for table in TABLES:
        assert node.query(f"SELECT count() FROM timeSeriesData({table})") == "0\n"
    assert (
        node.query("SELECT comment FROM system.tables WHERE database = 'default' AND name = 'ts_comment'")
        == "c\n"
    )

    node.restart_with_latest_version()

    for table in TABLES:
        database, name = table.split(".")
        # Version 0 names the column with samples `time_series`, later versions `samples`.
        assert (
            node.query(
                f"SELECT name FROM system.columns WHERE database = '{database}' AND table = '{name}' "
                "AND name IN ('time_series', 'samples')"
            )
            == "time_series\n"
        )
        assert node.query(f"SELECT count() FROM {table}") == "0\n"

    for table in [*TABLES, "default.ts_backup"]:
        node.query(f"DROP TABLE {table} SYNC")
    node.query("DROP DATABASE repl SYNC")
    node.query("DROP DATABASE ord SYNC")
