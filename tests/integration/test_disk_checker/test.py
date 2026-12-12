import re
import time
import pytest
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition


@pytest.fixture(scope="module")
def started_cluster():
    global cluster
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "test_disk_checker",
            main_configs=["config.xml"],
            with_minio=False,
            with_zookeeper=False,
            with_remote_database_disk=False,
            stay_alive=True,
        )
        # An embedded Keeper gives one configured disk two DiskLocal objects.
        cluster.add_instance(
            "test_disk_checker_keeper",
            main_configs=["config_keeper.xml"],
            with_minio=False,
            with_zookeeper=False,
            with_remote_database_disk=False,
            stay_alive=True,
        )
        cluster.add_instance(
            "test_disk_checker_unusable_path",
            with_minio=False,
            with_zookeeper=False,
            with_remote_database_disk=False,
            stay_alive=True,
        )
        cluster.start()

        node = cluster.instances["test_disk_checker"]
        node.exec_in_container(["bash", "-c", "mkdir -p /var/lib/clickhouse/path1"])
        node.exec_in_container(["bash", "-c", "mkdir -p /var/lib/clickhouse/path2"])

        yield cluster
    finally:
        cluster.shutdown()


def get_metric_value(node, metric_name):
    result = node.query(
        f"SELECT value FROM system.metrics WHERE metric = '{metric_name}'"
    ).strip()
    return int(result) if result else 0


def test_disk_checker_started_log(started_cluster):
    node = cluster.instances["test_disk_checker"]

    # ensure that the disk checker log line exists in server logs
    def assert_log_exists(disk_name):
        expected_log = f"Disk check for disk {disk_name} started with period 1.00 s"
        count = node.count_in_log(expected_log)
        return int(count) > 0

    wait_condition(lambda: assert_log_exists('test1'), lambda x: x, max_attempts=10, delay=1)
    wait_condition(lambda: assert_log_exists('test2'), lambda x: x, max_attempts=10, delay=1)


def test_two_check_threads_for_one_disk_use_distinct_check_files(started_cluster):
    """Two check threads on one disk must probe distinct files, otherwise their writes and
    unlinks collide and the self-check reports a healthy disk as failing and broken.
    """
    node = cluster.instances["test_disk_checker_keeper"]
    disk = "shared_with_keeper"

    # Without two startups there is no collision to detect and the rest passes vacuously.
    wait_condition(
        func=lambda: int(node.count_in_log(f"Disk check for disk {disk} started")),
        condition=lambda value: value == 2,
        max_attempts=30,
        delay=1,
    )

    check_files = node.grep_in_log(
        f"Disk check for disk {disk} started", filename="clickhouse-server.log"
    )
    names = set(re.findall(r"clickhouse_disk_checker_[0-9a-f-]+", check_files))
    assert len(names) == 2, f"expected two distinct check files, got {names}"

    # Give the two threads time to overlap on their probes.
    time.sleep(15)

    errors = node.count_in_log(f"<Error> {disk}::DiskLocalCheckThread")
    assert int(errors) == 0, f"disk check reported {errors} errors for a healthy disk"

    assert get_metric_value(node, "BrokenDisks") == 0


def test_disk_readonly_status(started_cluster):
    try:
        node = cluster.instances["test_disk_checker"]
        disk_path = "/var/lib/clickhouse/path1"

        # a hack to make disk readonly
        node.exec_in_container(["mount", "--bind", disk_path, disk_path])
        # need to retry making the dir readonly because periodic task creates temporary files there to check for write access
        mount_read_only_succeded = False
        for retry in range(10):
            try:
                node.exec_in_container(["mount", "-o", "remount,ro,bind", disk_path])
                mount_read_only_succeded = True
                break;
            except Exception:
                time.sleep(0.42);
        assert mount_read_only_succeded;

        # assert for metric with retries
        wait_condition(
            func=lambda: get_metric_value(node, "ReadonlyDisks"),
            condition=lambda value: value == 1,
            max_attempts=10,
            delay=1,
        )

        # restore the disk to writable state
        node.exec_in_container(["mount", "-o", "remount,rw,bind", disk_path])

        # again assert for metric with retries
        wait_condition(
            func=lambda: get_metric_value(node, "ReadonlyDisks"),
            condition=lambda value: value == 0,
            max_attempts=10,
            delay=1,
        )
    finally:
        try:
            node.exec_in_container(["umount", disk_path])
        except:
            pass


def test_detached_rows_survive_readonly_disk_and_merge(started_cluster):
    node = cluster.instances["test_disk_checker"]
    table = "readonly_detached_gap"
    disk_path = "/var/lib/clickhouse/path1"
    mounted = False
    try:
        node.query(
            f"CREATE TABLE {table} (k UInt32) ENGINE = MergeTree ORDER BY k "
            "SETTINGS storage_policy = 'mixed', old_parts_lifetime = 0, remove_empty_parts = 0"
        )
        node.query(f"INSERT INTO {table} VALUES (1)")
        node.query(
            f"OPTIMIZE TABLE {table} FINAL SETTINGS optimize_skip_merged_partitions = 0"
        )
        node.query(f"SYSTEM STOP MERGES {table}")
        node.query(f"INSERT INTO {table} VALUES (2)")
        node.query(f"INSERT INTO {table} VALUES (3)")
        parts = [
            row.split("\t")
            for row in node.query(
                f"SELECT name, disk_name FROM system.parts WHERE database = 'default' "
                f"AND table = '{table}' AND active ORDER BY min_block_number"
            ).splitlines()
        ]
        assert len(parts) == 3
        for index, disk in ((0, "test2"), (1, "test1"), (2, "test2")):
            part, current_disk = parts[index]
            if current_disk != disk:
                node.query(f"ALTER TABLE {table} MOVE PART '{part}' TO DISK '{disk}'")
        node.query(f"ALTER TABLE {table} DETACH PART '{parts[1][0]}'")

        node.exec_in_container(["mount", "--bind", disk_path, disk_path])
        mounted = True
        wait_condition(
            lambda: node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"mount -o remount,ro,bind {disk_path} && echo readonly || echo retry",
                ]
            ),
            lambda result: result.strip() == "readonly",
            max_attempts=30,
            delay=0.1,
        )
        wait_condition(
            lambda: node.query(
                "SELECT is_read_only FROM system.disks WHERE name = 'test1'"
            ),
            lambda result: result == "1\n",
            max_attempts=30,
            delay=1,
        )
        node.query(f"SYSTEM START MERGES {table}")
        node.query(f"OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 0")

        node.exec_in_container(["mount", "-o", "remount,rw,bind", disk_path])
        wait_condition(
            lambda: node.query(
                "SELECT is_read_only FROM system.disks WHERE name = 'test1'"
            ),
            lambda result: result == "0\n",
            max_attempts=30,
            delay=1,
        )
        node.query(f"ALTER TABLE {table} DETACH PARTITION tuple()")
        node.query(f"ALTER TABLE {table} ATTACH PARTITION tuple()")
        assert node.query(f"SELECT k FROM {table} ORDER BY k") == "1\n2\n3\n"
    finally:
        if mounted:
            node.exec_in_container(["mount", "-o", "remount,rw,bind", disk_path])
            node.exec_in_container(["umount", disk_path])
            wait_condition(
                lambda: node.query(
                    "SELECT is_read_only FROM system.disks WHERE name = 'test1'"
                ),
                lambda result: result == "0\n",
                max_attempts=30,
                delay=1,
            )
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")


def test_disk_broken_status(started_cluster):
    try:
        node = cluster.instances["test_disk_checker"]
        disk_path = "/var/lib/clickhouse/path2"

        # move the directory to simulate a borken disk
        node.exec_in_container(["mv", disk_path, f"{disk_path}_broken"])

        # assert for metric with retries
        wait_condition(
            func=lambda: get_metric_value(node, "BrokenDisks"),
            condition=lambda value: value == 1,
            max_attempts=10,
            delay=1,
        )

        # restore the previously moved directory
        node.exec_in_container(["mv", f"{disk_path}_broken", disk_path])
        # it looks like clickhouse needs to be restarted to recover from broken disk
        node.restart_clickhouse()

        # again assert for metric with retries
        wait_condition(
            func=lambda: get_metric_value(node, "BrokenDisks"),
            condition=lambda value: value == 0,
            max_attempts=10,
            delay=1,
        )
    finally:
        try:
            node.exec_in_container(["mv", f"{disk_path}_broken", disk_path])
        except:
            pass


def test_server_starts_with_unusable_local_disk_path(started_cluster):
    """A local disk whose directory cannot be created is marked broken at startup, and the access
    check must be skipped for it, otherwise the server does not start at all.
    """
    node = cluster.instances["test_disk_checker_unusable_path"]

    # A regular file in the middle of the path makes `create_directories` fail even for root.
    node.exec_in_container(["bash", "-c", "touch /var/lib/clickhouse/not_a_directory"])
    node.exec_in_container(
        [
            "bash",
            "-c",
            """cat > /etc/clickhouse-server/config.d/unusable_disk.xml << 'EOF'
<clickhouse>
    <storage_configuration>
        <disks>
            <unusable>
                <type>local</type>
                <path>/var/lib/clickhouse/not_a_directory/disk/</path>
            </unusable>
        </disks>
    </storage_configuration>
</clickhouse>
EOF""",
        ]
    )

    node.restart_clickhouse()

    assert node.query("SELECT is_broken FROM system.disks WHERE name = 'unusable'") == "1\n"
    assert node.contains_in_log("Skip access check for disk unusable (disk is broken)")


def test_broken_local_disk_is_skipped(started_cluster):
    """Operations that look for a table's files on every disk must skip a broken disk."""
    node = cluster.instances["test_disk_checker_unusable_path"]

    node.exec_in_container(
        [
            "bash",
            "-c",
            "ln -sfn loop_b /var/lib/clickhouse/loop_a && ln -sfn loop_a /var/lib/clickhouse/loop_b",
        ]
    )
    node.exec_in_container(
        [
            "bash",
            "-c",
            """cat > /etc/clickhouse-server/config.d/looped_disk.xml << 'EOF'
<clickhouse>
    <enable_system_unfreeze>true</enable_system_unfreeze>
    <storage_configuration>
        <disks>
            <looped>
                <type>local</type>
                <path>/var/lib/clickhouse/loop_a/disk/</path>
            </looped>
            <spare>
                <type>local</type>
                <path>/var/lib/clickhouse/spare_disk/</path>
            </spare>
        </disks>
        <policies>
            <with_looped>
                <volumes>
                    <main><disk>default</disk></main>
                    <broken><disk>looped</disk></broken>
                    <last><disk>spare</disk></last>
                </volumes>
                <move_factor>0</move_factor>
            </with_looped>
        </policies>
    </storage_configuration>
</clickhouse>
EOF""",
        ]
    )

    node.restart_clickhouse()
    assert node.query("SELECT is_broken FROM system.disks WHERE name = 'looped'") == "1\n"

    node.query("CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x")
    t_uuid = node.query("SELECT uuid FROM system.tables WHERE database = 'default' AND name = 't'").strip()
    t_spare = f"/var/lib/clickhouse/spare_disk/store/{t_uuid[:3]}/{t_uuid}"
    node.exec_in_container(["bash", "-c", f"mkdir -p {t_spare}/sentinel"])
    node.query("DROP TABLE t SYNC", settings={"max_execution_time": 30})
    assert node.exec_in_container(["bash", "-c", f"[ -e {t_spare} ] && echo present || echo absent"]) == "absent\n"

    node.query(
        "CREATE DATABASE ordinary_db ENGINE = Ordinary",
        settings={"allow_deprecated_database_ordinary": 1},
    )
    node.query("CREATE TABLE ordinary_db.t (x UInt8) ENGINE = MergeTree ORDER BY x")
    ordinary_spare = "/var/lib/clickhouse/spare_disk/data/ordinary_db/t"
    node.exec_in_container(["bash", "-c", f"mkdir -p {ordinary_spare}/sentinel"])
    node.query("DROP TABLE ordinary_db.t")
    assert node.exec_in_container(["bash", "-c", f"[ -e {ordinary_spare} ] && echo present || echo absent"]) == "absent\n"
    node.query("DROP DATABASE ordinary_db")

    node.query(
        "CREATE TABLE t2 (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'with_looped'"
    )
    node.query("INSERT INTO t2 VALUES (1)")
    part = node.query("SELECT name FROM system.parts WHERE table = 't2' AND active").strip()
    node.query(f"ALTER TABLE t2 MOVE PART '{part}' TO DISK 'spare'")
    node.query(f"ALTER TABLE t2 DETACH PART '{part}'")
    assert node.query("SELECT count() FROM system.detached_parts WHERE table = 't2'") == "1\n"
    node.query(f"ALTER TABLE t2 ATTACH PART '{part}'")
    assert node.query("SELECT count() FROM t2") == "1\n"

    frozen = node.query("SELECT name FROM system.parts WHERE table = 't2' AND active").strip()
    node.query("ALTER TABLE t2 FREEZE WITH NAME 'looped_backup'")
    node.query("ALTER TABLE t2 FREEZE WITH NAME 'looped_backup_2'")
    assert frozen in node.query(
        "ALTER TABLE t2 UNFREEZE WITH NAME 'looped_backup'", settings={"alter_partition_verbose_result": 1}
    )
    assert frozen in node.query("SYSTEM UNFREEZE WITH NAME 'looped_backup_2'")
    node.query("DROP TABLE t2 SYNC", settings={"max_execution_time": 30})
