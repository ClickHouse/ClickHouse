import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/storage.xml", "configs/policy.xml"],
    with_minio=True,
    stay_alive=True,
)

BACKGROUND_INSERT = {
    "distributed_foreground_insert": 0,
    "prefer_localhost_replica": 0,
}

POLICY_CONFIG = "/etc/clickhouse-server/config.d/policy.xml"
ONE_DISK = "<disk>disk_s3</disk>"
TWO_DISKS = "<disk>disk_s3</disk><disk>disk_local_plain_rewritable</disk>"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_create():
    node.query("CREATE OR REPLACE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x")

    error = node.query_and_get_error(
        "CREATE TABLE d AS t ENGINE = Distributed(one_shard, default, t, x, 's3_plain_rewritable')"
    )
    assert "does not keep its metadata on a local disk" in error
    assert node.query("EXISTS TABLE d") == "0\n"

    # Only the first volume of the policy is used, so the second one can have any disk.
    for x, policy in enumerate(["s3", "s3_plain_rewritable_second"]):
        node.query(
            f"CREATE TABLE d AS t ENGINE = Distributed(one_shard, default, t, x, '{policy}')"
        )
        node.query(f"INSERT INTO d VALUES ({x})", settings=BACKGROUND_INSERT)
        node.query("SYSTEM FLUSH DISTRIBUTED d")
        node.query("DROP TABLE d SYNC")

    assert node.query("SELECT x FROM t ORDER BY x") == "0\n1\n"
    node.query("DROP TABLE t SYNC")


def test_existing_table():
    # A unique name, so that the warning of an earlier run of this test does not match.
    table = f"d_{uuid.uuid4().hex}"
    warning = f"StorageDistributed .{table}.: Disk 'disk_local_plain_rewritable' does not keep its metadata on a local disk"

    node.query("CREATE OR REPLACE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x")
    node.query(
        f"CREATE TABLE {table} AS t ENGINE = Distributed(one_shard, default, t, x, 'changing')"
    )
    try:
        node.replace_in_config(POLICY_CONFIG, ONE_DISK, TWO_DISKS)
        node.query("SYSTEM RELOAD CONFIG")
        node.wait_for_log_line(warning)

        # The restart begins a new log file, so the next match is the warning of the load.
        node.restart_clickhouse()
        node.wait_for_log_line(warning)

        # The volume alternates its disks, so each of them gets one of the files.
        for x in range(2):
            node.query(f"INSERT INTO {table} VALUES ({x})", settings=BACKGROUND_INSERT)
        node.query(f"SYSTEM FLUSH DISTRIBUTED {table}")
        assert node.query("SELECT x FROM t ORDER BY x") == "0\n1\n"

        # A backup of such a table can be restored.
        node.query(
            f"BACKUP TABLE {table} TO Memory('b'); DROP TABLE {table} SYNC; RESTORE TABLE {table} FROM Memory('b')"
        )

        node.query(f"DROP TABLE {table} SYNC")
        node.query("DROP TABLE t SYNC")
    finally:
        # A disk cannot be removed from a policy without a restart.
        node.replace_in_config(POLICY_CONFIG, TWO_DISKS, ONE_DISK)
        node.restart_clickhouse()
