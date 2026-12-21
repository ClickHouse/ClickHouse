import os

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry, wait_condition

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    stay_alive=True,
    with_remote_database_disk=False,
    macros={"shard": 1, "replica": 1},
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.xml"],
    with_zookeeper=True,
    stay_alive=True,
    with_remote_database_disk=False,
    macros={"shard": 1, "replica": 2},
)

NO_WAIT = {"distributed_ddl_task_timeout": 0}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def create_database(db):
    for i, node in enumerate([node1, node2], start=1):
        node.query(
            f"CREATE DATABASE {db} ENGINE = Replicated('/clickhouse/databases/{db}', 's1', 'r{i}') "
            "SETTINGS max_retries_before_automatic_recovery = 3"
        )


def drop_database(db):
    if node2.get_process_pid("clickhouse") is None:
        node2.start_clickhouse()
    for node in [node1, node2]:
        node.query(f"DROP DATABASE IF EXISTS {db} SYNC")


def table_dir(db, table):
    uuid = node1.query(
        f"SELECT uuid FROM system.tables WHERE database = '{db}' AND name = '{table}'"
    ).strip()
    return f"store/{uuid[:3]}/{uuid}/"


def run_as_server(node, script):
    # The server must be able to move the planted files to `trash/`.
    node.exec_in_container(["bash", "-c", script], user=str(os.getuid()))


def plant_leftover(node, path):
    # What a MergeTree `CREATE` killed before its commit leaves behind.
    full_path = f"/var/lib/clickhouse/{path}"
    run_as_server(
        node, f"mkdir -p {full_path}detached && printf 1 > {full_path}format_version.txt"
    )


def check_database_is_not_stuck(db, table):
    # Waits for both replicas with the default `distributed_ddl_task_timeout`.
    node1.query(f"CREATE TABLE {db}.t3 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k")
    node1.query(f"INSERT INTO {db}.{table} VALUES (1)")
    node2.query(f"SYSTEM SYNC REPLICA {db}.{table}")
    assert node2.query(f"SELECT count() FROM {db}.{table}") == "1\n"


def test_replay_over_directory_without_data(started_cluster):
    db = "db_replay"
    create_database(db)
    try:
        node2.stop_clickhouse()
        node1.query(
            f"CREATE TABLE {db}.t1 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k",
            settings=NO_WAIT,
        )
        node1.query(f"CREATE TABLE {db}.s1 (k UInt64) ENGINE = Set", settings=NO_WAIT)
        t1_dir = table_dir(db, "t1")
        s1_dir = table_dir(db, "s1")
        plant_leftover(node2, t1_dir)
        run_as_server(node2, f"mkdir -p /var/lib/clickhouse/{s1_dir}tmp")

        node2.start_clickhouse()
        assert_eq_with_retry(
            node2,
            f"SELECT count() FROM system.tables WHERE database = '{db}' AND name IN ('t1', 's1')",
            "2",
            retry_count=120,
            sleep_time=1,
        )
        for path in [t1_dir, s1_dir]:
            assert node2.contains_in_log(
                f"Directory for table data {path} already exists. Will move it to"
            )

        check_database_is_not_stuck(db, "t1")
    finally:
        drop_database(db)


def test_recovery_keeps_directory_with_data(started_cluster):
    db = "db_recover"
    create_database(db)
    try:
        node2.stop_clickhouse()
        node1.query(
            f"CREATE TABLE {db}.t2 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k",
            settings=NO_WAIT,
        )
        t2_dir = table_dir(db, "t2")
        plant_leftover(node2, t2_dir)
        run_as_server(node2, f"touch /var/lib/clickhouse/{t2_dir}detached/keep")

        node2.start_clickhouse()
        # The log is rotated on every start, so this is the current start's line. It is logged right
        # after the server is completely started; before that, the check refuses any directory.
        wait_condition(
            lambda: int(node2.count_in_log("Ready for connections")),
            lambda count: count >= 1,
            max_attempts=120,
            delay=0.5,
        )
        # Logged by the recovery of the lost replica, after the replay failed
        # `max_retries_before_automatic_recovery` times. The second line comes from an attempt
        # made after the first was logged, so after the server was completely started.
        node2.wait_for_log_line(
            f"Error on initialization of {db}: .*{t2_dir} already exists",
            timeout=180,
            look_behind_lines=0,
            repetitions=2,
        )
        assert node2.query(f"EXISTS TABLE {db}.t2") == "0\n"
        assert node2.path_exists(f"/var/lib/clickhouse/{t2_dir}detached/keep")

        run_as_server(node2, f"rm /var/lib/clickhouse/{t2_dir}detached/keep")
        assert_eq_with_retry(
            node2, f"EXISTS TABLE {db}.t2", "1", retry_count=120, sleep_time=1
        )
        assert node2.contains_in_log(
            f"Directory for table data {t2_dir} already exists. Will move it to"
        )

        check_database_is_not_stuck(db, "t2")
    finally:
        drop_database(db)
