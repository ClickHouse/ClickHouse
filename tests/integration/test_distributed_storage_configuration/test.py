# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name
# pylint: disable=line-too-long

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/overrides.xml"],
    tmpfs=[
        "/test_dist_conf_disk1:size=100M",
        "/test_dist_conf_disk2:size=100M",
        "/test_dist_conf_disk2/user_files:size=10M",
        "/var/lib/clickhouse/user_files/other_fs:size=10M",
    ],
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        node.query("DROP DATABASE IF EXISTS test")
        node.query("CREATE DATABASE test")
        yield cluster
    finally:
        cluster.shutdown()


def _dist_mon_dir(node, root, table):
    """Per-shard queue directory of `table` on `root`, taken from the server's own path.

    An Atomic database keys the data directory by UUID, so it cannot be spelled out here.
    """
    for path in node.query(
        "SELECT arrayJoin(data_paths) FROM system.tables "
        "WHERE database = 'test' AND name = '{table}'".format(table=table)
    ).splitlines():
        if path.startswith("/{root}/".format(root=root)):
            # only the second shard is remote, hence `shard2_replica1`
            return path.rstrip("/") + "/shard2_replica1"
    return None


def _files_in_dist_mon(node, root, table):
    directory = _dist_mon_dir(node, root, table)
    if directory is None:
        return 0
    return int(
        node.exec_in_container(
            [
                "bash",
                "-c",
                # `-maxdepth 1` to avoid /tmp/ subdirectory
                "find '{directory}' -maxdepth 1 -type f 2>/dev/null | wc -l".format(
                    directory=directory
                ),
            ]
        ).split("\n")[0]
    )


def test_insert(start_cluster):
    node.query("DROP TABLE IF EXISTS test.foo")
    node.query("CREATE TABLE test.foo (key Int) Engine=Memory()")
    node.query(
        """
    CREATE TABLE test.dist_foo (key Int)
    Engine=Distributed(
        test_cluster_two_shards,
        test,
        foo,
        key%2,
        'jbod_policy'
    )
    """
    )
    # manual only (but only for remote node)
    node.query("SYSTEM STOP DISTRIBUTED SENDS test.dist_foo")

    node.query("INSERT INTO test.dist_foo SELECT * FROM numbers(100)")
    assert _files_in_dist_mon(node, "test_dist_conf_disk1", "dist_foo") == 1
    assert _files_in_dist_mon(node, "test_dist_conf_disk2", "dist_foo") == 0

    assert node.query("SELECT count() FROM test.dist_foo") == "100\n"
    node.query("SYSTEM FLUSH DISTRIBUTED test.dist_foo")
    assert node.query("SELECT count() FROM test.dist_foo") == "200\n"

    #
    # RENAME
    #
    node.query("RENAME TABLE test.dist_foo TO test.dist2_foo")

    node.query("INSERT INTO test.dist2_foo SELECT * FROM numbers(100)")
    assert _files_in_dist_mon(node, "test_dist_conf_disk1", "dist2_foo") == 0
    assert _files_in_dist_mon(node, "test_dist_conf_disk2", "dist2_foo") == 1

    assert node.query("SELECT count() FROM test.dist2_foo") == "300\n"
    node.query("SYSTEM FLUSH DISTRIBUTED test.dist2_foo")
    assert node.query("SELECT count() FROM test.dist2_foo") == "400\n"

    #
    # DROP
    #
    # Resolve the directories while the table still exists, otherwise the check below asserts
    # nothing.
    data_paths = node.query(
        "SELECT arrayJoin(data_paths) FROM system.tables "
        "WHERE database = 'test' AND name = 'dist2_foo'"
    ).splitlines()
    assert len(data_paths) == 2, data_paths

    # SYNC: an Atomic database removes the data directory in the background otherwise.
    node.query("DROP TABLE test.dist2_foo SYNC")
    for path in data_paths:
        node.exec_in_container(["bash", "-c", "test ! -e '{}'".format(path)])


def test_attach_from_path_with_pending_queue(start_cluster):
    """`ATTACH TABLE ... FROM '<dir>'` of a `Distributed` table whose directory still has queued files.

    The table creates its async insert queues from the source directory before the data is moved
    to the table's own path, so the queues must be recreated from the new location afterwards:
    otherwise they keep pointing at the files in `user_files`, which are gone, and the rows are
    never sent.

    When the data cannot be moved, the query fails but the table stays attached to the source
    directory, and the files there must still be sent. This includes the files on the disks that
    were moved before another disk failed.
    """
    staged_dir = "dist_spool_staged"
    staged_path = "/var/lib/clickhouse/user_files/" + staged_dir
    other_fs_dir = "other_fs/dist_spool_staged"
    other_fs_path = "/var/lib/clickhouse/user_files/" + other_fs_dir
    # `disk1` is moved first. `disk2` cannot be moved, its `user_files` is another filesystem.
    two_disks_dir = "dist_spool_two_disks"
    two_disks_path = "/test_dist_conf_disk1/user_files/" + two_disks_dir
    remove_staged = "rm -rf '{}' '{}' '{}'".format(
        staged_path, other_fs_path, two_disks_path
    )

    node.query("DROP TABLE IF EXISTS test.spool SYNC")
    node.query("DROP TABLE IF EXISTS test.recovered SYNC")
    node.query("DROP TABLE IF EXISTS test.not_moved SYNC")
    node.query("DROP TABLE IF EXISTS test.partly_moved SYNC")
    node.query("DROP TABLE IF EXISTS test.spool_target")
    node.exec_in_container(["bash", "-c", remove_staged])

    # The target table is created only after the queue is checked, so that nothing is sent before.
    # `prefer_localhost_replica = 0` queues the row instead of inserting it locally.
    distributed_engine = "Distributed(test_cluster_two_shards, test, spool_target, x) SETTINGS flush_on_detach = 0"
    two_disks_engine = "Distributed(test_cluster_two_shards, test, spool_target, x, 'jbod_policy') SETTINGS flush_on_detach = 0"
    node.query("CREATE TABLE test.spool (x UInt32) ENGINE = " + distributed_engine)
    node.query("SYSTEM STOP DISTRIBUTED SENDS test.spool")
    node.query(
        "INSERT INTO test.spool SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0 VALUES (1)"
    )
    assert (
        node.query(
            "SELECT data_files FROM system.distribution_queue "
            "WHERE database = 'test' AND table = 'spool'"
        )
        == "1\n"
    )

    data_path = node.query(
        "SELECT data_paths[1] FROM system.tables WHERE database = 'test' AND name = 'spool'"
    ).strip()
    node.exec_in_container(["bash", "-c", "mkdir -p /test_dist_conf_disk1/user_files"])
    for path in (staged_path, other_fs_path, two_disks_path):
        node.exec_in_container(
            ["bash", "-c", "cp -a '{}' '{}'".format(data_path, path)]
        )
    node.query("DROP TABLE test.spool SYNC")

    node.query(
        "ATTACH TABLE test.recovered FROM '{}/' (x UInt32) ENGINE = {}".format(
            staged_dir, distributed_engine
        )
    )
    node.query("SYSTEM STOP DISTRIBUTED SENDS test.recovered")
    assert (
        node.query(
            "SELECT data_files FROM system.distribution_queue "
            "WHERE database = 'test' AND table = 'recovered'"
        )
        == "1\n"
    )

    # A rename cannot cross filesystems. The capitalization of the error depends on the libc.
    for table, directory, engine in (
        ("not_moved", other_fs_dir, distributed_engine),
        ("partly_moved", two_disks_dir, two_disks_engine),
    ):
        error = node.query_and_get_error(
            "ATTACH TABLE test.{} FROM '{}/' (x UInt32) ENGINE = {}".format(
                table, directory, engine
            )
        )
        assert "cross-device link" in error.lower(), error
        node.query("SYSTEM STOP DISTRIBUTED SENDS test." + table)

    node.query("CREATE TABLE test.spool_target (x UInt32) ENGINE = Memory")
    node.query("SYSTEM FLUSH DISTRIBUTED test.recovered")
    assert node.query("SELECT * FROM test.spool_target") == "1\n"
    assert (
        node.query(
            "SELECT data_files, broken_data_files FROM system.distribution_queue "
            "WHERE database = 'test' AND table = 'recovered'"
        )
        == "0\t0\n"
    )

    node.query("SYSTEM FLUSH DISTRIBUTED test.not_moved")
    assert node.query("SELECT * FROM test.spool_target") == "1\n1\n"
    node.query("SYSTEM FLUSH DISTRIBUTED test.partly_moved")
    assert node.query("SELECT * FROM test.spool_target") == "1\n1\n1\n"

    node.query("DROP TABLE test.recovered SYNC")
    node.query("DROP TABLE test.not_moved SYNC")
    node.query("DROP TABLE test.partly_moved SYNC")
    node.query("DROP TABLE test.spool_target")
    node.exec_in_container(["bash", "-c", remove_staged])
