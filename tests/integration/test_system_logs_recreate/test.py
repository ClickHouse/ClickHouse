# pylint: disable=line-too-long
# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node_default",
    main_configs=["configs/config.d/storage_configuration.xml"],
    stay_alive=True,
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def count_generations(table):
    """The number of generations of a system log table: the table itself plus
    the `<table>_0`, `<table>_1`, ... it was renamed to when its structure
    changed. Other tables whose name merely starts with the same prefix are not
    counted."""
    return int(
        node.query(
            "SELECT count() FROM system.tables WHERE database = 'system' "
            f"AND match(name, '^{table}(_[0-9]+)?$')"
        )
    )


def test_system_logs_recreate():
    system_logs = [
        # enabled by default
        "query_log",
        "query_metric_log",
        "query_thread_log",
        "part_log",
        "trace_log",
        "metric_log",
        "error_log",
    ]

    try:
        node.query("SYSTEM FLUSH LOGS")
        for table in system_logs:
            assert "ENGINE = MergeTree" in node.query(
                f"SHOW CREATE TABLE system.{table}"
            )
            assert "ENGINE = `Null`" not in node.query(
                f"SHOW CREATE TABLE system.{table}"
            )
            assert count_generations(table) == 1

        # NOTE: we use zzz- prefix to make it the last file,
        # so that it will be applied last.
        for table in system_logs:
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"""echo "
            <clickhouse>
                <{table}>
                    <engine>ENGINE = Null</engine>
                    <partition_by remove='remove'/>
                </{table}>
            </clickhouse>
            " > /etc/clickhouse-server/config.d/zzz-override-{table}.xml
            """,
                ]
            )

        node.restart_clickhouse()
        node.query("SYSTEM FLUSH LOGS")
        for table in system_logs:
            assert "ENGINE = MergeTree" not in node.query(
                f"SHOW CREATE TABLE system.{table}"
            )
            assert "ENGINE = `Null`" in node.query(f"SHOW CREATE TABLE system.{table}")
            assert count_generations(table) == 2

        # apply only storage_policy for all system tables
        for table in system_logs:
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"""echo "
            <clickhouse>
                <{table}>
                    <storage_policy>system_tables</storage_policy>
                </{table}>
            </clickhouse>
            " > /etc/clickhouse-server/config.d/zzz-override-{table}.xml
            """,
                ]
            )
        node.restart_clickhouse()
        node.query("SYSTEM FLUSH LOGS")
        import logging

        for table in system_logs:
            create_table_sql = node.query(
                f"SHOW CREATE TABLE system.{table} FORMAT TSVRaw"
            )
            logging.debug(
                "With storage policy, SHOW CREATE TABLE system.%s is: %s",
                table,
                create_table_sql,
            )
            assert "ENGINE = MergeTree" in create_table_sql
            assert "ENGINE = `Null`" not in create_table_sql
            # Not necessarily right after `SETTINGS`: a log can add its own engine settings
            # (e.g. the bucketed `Map` serialization of the `bucketed` schema of `metric_log`).
            assert "storage_policy = 'system_tables'" in create_table_sql
            assert count_generations(table) == 3

        for table in system_logs:
            node.exec_in_container(
                ["rm", f"/etc/clickhouse-server/config.d/zzz-override-{table}.xml"]
            )

        node.restart_clickhouse()
        node.query("SYSTEM FLUSH LOGS")
        for table in system_logs:
            assert "ENGINE = MergeTree" in node.query(
                f"SHOW CREATE TABLE system.{table}"
            )
            assert "ENGINE = `Null`" not in node.query(
                f"SHOW CREATE TABLE system.{table}"
            )
            assert count_generations(table) == 4

        node.query("SYSTEM FLUSH LOGS")
        # Ensure that there was no superfluous RENAME's
        # IOW that the table created only when the structure is indeed different.
        for table in system_logs:
            assert count_generations(table) == 4
    finally:
        for table in system_logs:
            for syffix in range(3):
                node.query(f"DROP TABLE IF EXISTS system.{table}_{syffix} sync")


def test_drop_system_log():
    node.exec_in_container(
        [
            "bash",
            "-c",
            """echo "
        <clickhouse>
            <query_log>
                <flush_interval_milliseconds replace=\\"replace\\">1000000</flush_interval_milliseconds>
            </query_log>
        </clickhouse>
        " > /etc/clickhouse-server/config.d/yyy-override-query_log.xml
        """,
        ]
    )
    node.restart_clickhouse()
    node.query("select 1")
    node.query("system flush logs")
    node.query("select 2")
    node.query("system flush logs")
    assert node.query("select count() >= 2 from system.query_log") == "1\n"

    node.query("drop table system.query_log sync")
    node.query("select 3")
    node.query("system flush logs")
    assert node.query("select count() >= 1 from system.query_log") == "1\n"

    node.query("drop table system.query_log sync")
    node.restart_clickhouse()
    node.query("system flush logs")
    assert (
        node.query("select count() >= 0 from system.query_log") == "1\n"
    )  # we check that query_log just exists

    node.exec_in_container(
        ["rm", "/etc/clickhouse-server/config.d/yyy-override-query_log.xml"]
    )
    node.restart_clickhouse()


def test_materialized_view_over_rotated_system_log():
    # https://github.com/ClickHouse/ClickHouse/issues/124177
    override = "/etc/clickhouse-server/config.d/zzz-override-query_log-ttl.xml"
    rotated = "SELECT name FROM system.tables WHERE database = 'system' AND match(name, '^query_log_[0-9]+$') ORDER BY name"
    try:
        node.query("SYSTEM FLUSH LOGS")
        rotated_before = node.query(rotated)
        node.query(
            "CREATE TABLE default.dst_124177 (log_comment String) ENGINE = MergeTree ORDER BY tuple()"
        )
        node.query(
            "CREATE MATERIALIZED VIEW default.mv_124177 TO default.dst_124177 "
            "AS SELECT log_comment FROM system.query_log WHERE type = 'QueryFinish'"
        )
        node.query("SELECT 1", settings={"log_comment": "before_rotation_124177"})
        node.query("SYSTEM FLUSH LOGS")
        assert (
            node.query(
                "SELECT count() FROM default.dst_124177 WHERE log_comment = 'before_rotation_124177'"
            )
            == "1\n"
        )

        # A TTL changes the definition of query_log, so the next start renames it to query_log_N.
        node.exec_in_container(
            [
                "bash",
                "-c",
                f"echo '<clickhouse><query_log><ttl>event_date + INTERVAL 30 DAY DELETE</ttl></query_log></clickhouse>' > {override}",
            ]
        )
        node.restart_clickhouse()
        node.query("SELECT 1", settings={"log_comment": "after_rotation_124177"})
        node.query("SYSTEM FLUSH LOGS")

        assert node.query(rotated) != rotated_before
        # Not counting the `ci_logs_export_query_log_watcher` of the CI logs export, see
        # tests/integration/helpers/ci_logs_export.py.
        assert (
            node.query(
                "SELECT arrayFilter(name -> name != 'ci_logs_export_query_log_watcher', dependencies_table) "
                "FROM system.tables WHERE database = 'system' AND name = 'query_log'"
            )
            == "['mv_124177']\n"
        )
        assert (
            node.query(
                "SELECT count() FROM default.dst_124177 WHERE log_comment = 'after_rotation_124177'"
            )
            == "1\n"
        )
    finally:
        node.query("DROP TABLE IF EXISTS default.mv_124177 SYNC")
        node.query("DROP TABLE IF EXISTS default.dst_124177 SYNC")
        node.exec_in_container(["rm", "-f", override])
        # Removing the TTL rotates query_log once more.
        node.restart_clickhouse()
        node.query("SYSTEM FLUSH LOGS")
        for name in node.query(rotated).split():
            node.query(f"DROP TABLE IF EXISTS system.{name} SYNC")


def test_lazy_load_rotated_system_log():
    rotation_config = "/etc/clickhouse-server/config.d/zzz-rotate-query-log.xml"
    lazy_config = "/etc/clickhouse-server/config.d/zzz-lazy-system-database.xml"
    flag = "/var/lib/clickhouse/flags/force_restore_data"
    orphan = "/var/lib/clickhouse/data/system/lazy_load_orphan"
    ttl_table = "lazy_load_ttl_archive"
    rotated_uuids = []

    def active_log_uuid():
        return node.query(
            "SELECT uuid FROM system.tables WHERE database = 'system' AND name = 'query_log'"
        ).strip()

    def write_config(path, contents):
        node.exec_in_container(["bash", "-ec", f"printf '%s\\n' '{contents}' > {path}"])

    try:
        node.query("SELECT 1", settings={"log_comment": "before_lazy_log_rotation"})
        node.query("SYSTEM FLUSH LOGS")
        uuid = active_log_uuid()
        assert uuid
        rotated_uuids.append(uuid)
        original_table = f"FROM system.tables WHERE database = 'system' AND uuid = '{uuid}'"
        node.query(
            f"CREATE TABLE system.{ttl_table} (d DateTime) ENGINE = MergeTree "
            "ORDER BY d TTL d + INTERVAL 1 DAY"
        )

        write_config(
            lazy_config,
            "<clickhouse><lazy_load_system_database>true</lazy_load_system_database></clickhouse>",
        )
        write_config(
            rotation_config,
            "<clickhouse><query_log><ttl>event_date + INTERVAL 30 DAY DELETE</ttl></query_log></clickhouse>",
        )
        node.restart_clickhouse()
        node.query("SELECT 1", settings={"log_comment": "after_lazy_log_rotation"})
        node.query("SYSTEM FLUSH LOGS")
        rotated_uuids.append(active_log_uuid())
        archive = node.query(f"SELECT name {original_table}").strip()
        assert archive.startswith("query_log_")
        assert (
            node.query(
                "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' "
                "AND log_comment = 'after_lazy_log_rotation'"
            )
            == "1\n"
        )
        link = f"/var/lib/clickhouse/data/system/{archive}"
        target = node.exec_in_container(["readlink", link])
        node.exec_in_container(["ln", "-s", target.strip(), orphan])

        node.restart_clickhouse()
        assert node.query(f"SELECT engine {original_table}") == "TableProxy\n"
        assert (
            node.query(
                "SELECT engine FROM system.tables WHERE database = 'system' "
                f"AND name = '{ttl_table}'"
            )
            == "MergeTree\n"
        )
        node.exec_in_container(["test", "!", "-L", orphan])
        assert node.exec_in_container(["readlink", link]) == target
        assert (
            node.query(
                f"SELECT count() FROM system.{archive} WHERE type = 'QueryFinish' "
                "AND log_comment = 'before_lazy_log_rotation'"
            )
            == "1\n"
        )
        assert node.query(f"SELECT engine {original_table}") == "MergeTree\n"

        node.exec_in_container(["touch", flag], privileged=True)
        node.restart_clickhouse()
        assert node.query(f"SELECT engine {original_table}") == "MergeTree\n"
        assert node.exec_in_container(["readlink", link]) == target
    finally:
        node.exec_in_container(
            ["rm", "-f", flag, orphan, lazy_config, rotation_config], privileged=True
        )
        node.restart_clickhouse()
        node.query("SYSTEM FLUSH LOGS")
        for uid in filter(None, rotated_uuids):
            archive = node.query(
                "SELECT name FROM system.tables WHERE database = 'system' "
                f"AND uuid = '{uid}' AND startsWith(name, 'query_log_')"
            ).strip()
            if archive:
                node.query(f"DROP TABLE system.{archive} SYNC")
        node.query(f"DROP TABLE IF EXISTS system.{ttl_table} SYNC")
