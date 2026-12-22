import random
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)


def _umount_with_retry(node, mount_point, retries=15, delay=0.1, jitter=1.0):
    """Run ``umount`` on a container mount point, retrying briefly on EBUSY.

    The disk health check thread (controlled by ``local_disk_check_period_ms``)
    periodically opens files under storage paths, so ``umount`` can transiently
    fail with ``target is busy``. Only that error is retried; anything else, and
    the final attempt, propagates unchanged so genuine failures still surface.

    ``jitter`` must span a whole check period: sleeping a fixed amount would
    keep every retry at the same phase of the checker loop, so a first collision
    could repeat. Sleeping ``delay`` plus a uniform sample over one period makes
    the next attempt's phase independent of the current one.
    """
    for _ in range(retries - 1):
        try:
            node.exec_in_container(
                ["bash", "-c", "umount {}".format(mount_point)],
                privileged=True,
                user="root",
            )
            return
        except Exception as e:
            if "target is busy" not in str(e):
                raise
            time.sleep(delay + random.uniform(0, jitter))
    node.exec_in_container(
        ["bash", "-c", "umount {}".format(mount_point)],
        privileged=True,
        user="root",
    )


node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/config.d/storage_configuration.xml",
    ],
    with_zookeeper=True,
    stay_alive=True,
    tmpfs=["/test_jbod_ha_jbod1:size=100M", "/test_jbod_ha_jbod2:size=100M", "/test_jbod_ha_jbod3:size=100M"],
    macros={"shard": 0, "replica": 1},
)


node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/config.d/storage_configuration.xml"],
    with_zookeeper=True,
    stay_alive=True,
    tmpfs=["/test_jbod_ha_jbod1:size=100M", "/test_jbod_ha_jbod2:size=100M", "/test_jbod_ha_jbod3:size=100M"],
    macros={"shard": 0, "replica": 2},
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_jbod_ha(start_cluster):
    try:
        for i, node in enumerate([node1, node2]):
            node.query(
                """
                CREATE TABLE tbl (p UInt8, d String)
                ENGINE = ReplicatedMergeTree('/clickhouse/tbl', '{}')
                PARTITION BY p
                ORDER BY tuple()
                SETTINGS
                    storage_policy = 'jbod',
                    old_parts_lifetime = 1,
                    cleanup_delay_period = 1,
                    cleanup_delay_period_random_add = 2,
                    cleanup_thread_preferred_points_per_iteration=0,
                    max_bytes_to_merge_at_max_space_in_pool = 4096
            """.format(
                    i
                )
            )

        for i in range(50):
            # around 1k per block
            node1.query(
                "insert into tbl select randConstant() % 2, randomPrintableASCII(16) from numbers(50)"
            )

        node2.query("SYSTEM SYNC REPLICA tbl", timeout=10)

        # Mimic disk failure
        #
        # NOTE: you cannot do one of the following:
        # - chmod 000 - this will not block access to the owner of the namespace,
        #   and running clickhouse from non-root user is very tricky in this
        #   sandbox.
        # - unmount it, to replace with something else because in this case you
        #   will loose tmpfs and besides clickhouse works from root, so it will
        #   still be able to write/read from/to it.
        #
        # So it simply mounts over tmpfs, proc, and this will throw exception
        # for read, because there is no such file and does not allows writes
        # either.
        node1.exec_in_container(
            ["bash", "-c", "mount -t proc proc /test_jbod_ha_jbod1"], privileged=True, user="root"
        )

        # The disk checker (see `local_disk_check_period_ms`) marks jbod1 as broken.
        assert_eq_with_retry(
            node1,
            "select total_space from system.disks where name = 'jbod1'",
            "0",
            retry_count=120,
            sleep_time=0.5,
        )

        # A query that reads the data fails on a part of the lost disk and reports it, and then the parts
        # of the lost disk are checked. Their directories are gone together with the disk, so there is
        # nothing to keep in `detached`, and it must not prevent the replica from forgetting these parts
        # and from fetching them again from the other replica to the remaining disks.
        # Note that `count(p)` would not show it: it is answered from the metadata of the parts in memory,
        # without reading from the disk.
        assert_eq_with_retry(
            node1,
            "select count(), sum(length(d)) from tbl",
            "2500\t40000",
            retry_count=240,
            sleep_time=0.5,
        )
        assert_eq_with_retry(
            node1,
            "select count() from system.parts where table = 'tbl' and active and disk_name = 'jbod1'",
            "0",
            retry_count=240,
            sleep_time=0.5,
        )

        # Mimic disk recovery
        #
        # NOTE: this will unmount only proc from /test_jbod_ha_jbod1 and leave tmpfs
        _umount_with_retry(node1, "/test_jbod_ha_jbod1")

        node1.restart_clickhouse()
        time.sleep(5)

        assert (
            int(
                node1.query("select total_space from system.disks where name = 'jbod1'")
            )
            > 0
        )

    finally:
        for node in [node1, node2]:
            node.query("DROP TABLE IF EXISTS tbl SYNC")


def test_jbod_ha_fetch_partition(start_cluster):
    try:
        for i, node in enumerate([node1, node2]):
            node.query(
                """
                CREATE TABLE tbl (p UInt8, d String)
                ENGINE = ReplicatedMergeTree('/clickhouse/tbl_{}', '{}')
                PARTITION BY p
                ORDER BY tuple()""".format(
                    i + 1, i
                )
            )

        node1.query(
            "insert into tbl select 0, 'foo' from numbers(10)"
        )

        # Mimic disk failure
        node2.exec_in_container(
            ["bash", "-c", "mount -t proc proc /test_jbod_ha_jbod1"], privileged=True, user="root"
        )
        time.sleep(5)

        # FETCH PARTITION will check for detached parts with same name in all disks
        # It will throw exception if the check doesn't handle broken disk properly
        node2.query("ALTER TABLE tbl FETCH PARTITION 0 FROM '/clickhouse/tbl_1'")
        node2.query("ALTER TABLE tbl ATTACH PARTITION 0")

        assert int(node2.query("select count(p) from tbl")) == 10

        # Mimic disk recovery, just in case we add more tests later
        _umount_with_retry(node2, "/test_jbod_ha_jbod1")

        node2.restart_clickhouse()

    finally:
        for node in [node1, node2]:
            node.query("DROP TABLE IF EXISTS tbl SYNC")
