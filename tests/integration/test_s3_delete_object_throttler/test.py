import time
import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/storage_conf.xml",
        "configs/s3_delete_throttler.xml",
    ],
    with_minio=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_event_value(instance, event_name):
    res = instance.query(
        f"SELECT value FROM system.events WHERE event = '{event_name}'"
    ).strip()
    return int(res) if res else 0


def wait_for_deleted_keys(instance, keys_before, expected_min_delta, timeout_sec=30):
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        delta = get_event_value(instance, "S3DeleteObjectsKeysRequested") - keys_before
        if delta >= expected_min_delta:
            return delta
        time.sleep(0.2)
    return get_event_value(instance, "S3DeleteObjectsKeysRequested") - keys_before


def create_multi_part_table(instance, table_name, num_parts=60):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {table_name} SYNC;
        CREATE TABLE {table_name}
        (
            p UInt64,
            v String
        )
        ENGINE = MergeTree
        PARTITION BY p
        ORDER BY p
        SETTINGS storage_policy = 's3_policy'
        """
    )
    instance.query(
        f"""
        INSERT INTO {table_name}
        SELECT number, concat('val_', toString(number))
        FROM numbers({num_parts})
        SETTINGS max_partitions_per_insert_block = {num_parts + 10}
        """
    )


def test_s3_delete_object_throttler_and_disk_hot_reload(started_cluster):
    num_parts = 60

    # Phase 1: ServerSettings s3_max_delete_objects_per_second=30, burst=10 are active.
    create_multi_part_table(node, "test_delete_throttle_p1", num_parts=num_parts)

    keys_before = get_event_value(node, "S3DeleteObjectsKeysRequested")
    s3_count_before = get_event_value(node, "S3DeleteObjectThrottlerCount")
    s3_blocked_before = get_event_value(node, "S3DeleteObjectThrottlerBlocked")
    s3_sleep_before = get_event_value(node, "S3DeleteObjectThrottlerSleepMicroseconds")
    disk_count_before = get_event_value(node, "DiskS3DeleteObjectThrottlerCount")
    disk_blocked_before = get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked")
    disk_sleep_before = get_event_value(
        node, "DiskS3DeleteObjectThrottlerSleepMicroseconds"
    )

    node.query("DROP TABLE test_delete_throttle_p1 SYNC")
    keys_delta = wait_for_deleted_keys(node, keys_before, num_parts)

    s3_count_delta = get_event_value(node, "S3DeleteObjectThrottlerCount") - s3_count_before
    s3_blocked_delta = (
        get_event_value(node, "S3DeleteObjectThrottlerBlocked") - s3_blocked_before
    )
    s3_sleep_delta = (
        get_event_value(node, "S3DeleteObjectThrottlerSleepMicroseconds") - s3_sleep_before
    )
    disk_count_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerCount") - disk_count_before
    )
    disk_blocked_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked") - disk_blocked_before
    )
    disk_sleep_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerSleepMicroseconds")
        - disk_sleep_before
    )

    assert keys_delta >= num_parts
    assert s3_count_delta >= num_parts
    assert disk_count_delta >= num_parts
    assert s3_blocked_delta >= 1
    assert disk_blocked_delta >= 1
    assert s3_sleep_delta > 0
    assert disk_sleep_delta > 0

    # Phase 2: Hot-reload disk config to disable delete object throttling (rate = 0).
    node.replace_config(
        "/etc/clickhouse-server/config.d/storage_conf.xml",
        """<clickhouse>
    <storage_configuration>
        <disks>
            <s3_disk>
                <type>s3</type>
                <endpoint>http://minio1:9001/root/data/</endpoint>
                <access_key_id>minio</access_key_id>
                <secret_access_key>ClickHouse_Minio_P@ssw0rd</secret_access_key>
                <s3_max_delete_objects_per_second>0</s3_max_delete_objects_per_second>
            </s3_disk>
        </disks>
        <policies>
            <s3_policy>
                <volumes>
                    <main>
                        <disk>s3_disk</disk>
                    </main>
                </volumes>
            </s3_policy>
        </policies>
    </storage_configuration>
</clickhouse>
""",
    )
    node.query("SYSTEM RELOAD CONFIG")

    create_multi_part_table(node, "test_delete_throttle_p2", num_parts=num_parts)

    keys_before = get_event_value(node, "S3DeleteObjectsKeysRequested")
    disk_count_before = get_event_value(node, "DiskS3DeleteObjectThrottlerCount")
    disk_blocked_before = get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked")

    node.query("DROP TABLE test_delete_throttle_p2 SYNC")
    keys_delta = wait_for_deleted_keys(node, keys_before, num_parts)

    disk_count_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerCount") - disk_count_before
    )
    disk_blocked_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked") - disk_blocked_before
    )

    assert keys_delta >= num_parts
    assert disk_count_delta == 0
    assert disk_blocked_delta == 0

    # Phase 3: Hot-reload disk config to re-enable delete object throttling with a disk override.
    node.replace_config(
        "/etc/clickhouse-server/config.d/storage_conf.xml",
        """<clickhouse>
    <storage_configuration>
        <disks>
            <s3_disk>
                <type>s3</type>
                <endpoint>http://minio1:9001/root/data/</endpoint>
                <access_key_id>minio</access_key_id>
                <secret_access_key>ClickHouse_Minio_P@ssw0rd</secret_access_key>
                <s3_max_delete_objects_per_second>30</s3_max_delete_objects_per_second>
                <s3_max_delete_objects_burst>10</s3_max_delete_objects_burst>
            </s3_disk>
        </disks>
        <policies>
            <s3_policy>
                <volumes>
                    <main>
                        <disk>s3_disk</disk>
                    </main>
                </volumes>
            </s3_policy>
        </policies>
    </storage_configuration>
</clickhouse>
""",
    )
    node.query("SYSTEM RELOAD CONFIG")

    create_multi_part_table(node, "test_delete_throttle_p3", num_parts=num_parts)

    keys_before = get_event_value(node, "S3DeleteObjectsKeysRequested")
    disk_count_before = get_event_value(node, "DiskS3DeleteObjectThrottlerCount")
    disk_blocked_before = get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked")
    disk_sleep_before = get_event_value(
        node, "DiskS3DeleteObjectThrottlerSleepMicroseconds"
    )

    node.query("DROP TABLE test_delete_throttle_p3 SYNC")
    keys_delta = wait_for_deleted_keys(node, keys_before, num_parts)

    disk_count_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerCount") - disk_count_before
    )
    disk_blocked_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerBlocked") - disk_blocked_before
    )
    disk_sleep_delta = (
        get_event_value(node, "DiskS3DeleteObjectThrottlerSleepMicroseconds")
        - disk_sleep_before
    )

    assert keys_delta >= num_parts
    assert disk_count_delta >= num_parts
    assert disk_blocked_delta >= 1
    assert disk_sleep_delta > 0
