#!/usr/bin/env python3
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.mock_servers import start_s3_mock

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/storage.xml", "configs/test_logger.xml"],
    with_minio=True,
)

DISK = "slow_down_disk"
# Errors injected into `DeleteObjects` by the mock. Each one fails one removal task.
SLOW_DOWN_COUNT = 12


@pytest.fixture(scope="module")
def broken_s3():
    try:
        cluster.start()
        yield start_s3_mock(cluster, "broken_s3", "8083")
    finally:
        cluster.shutdown()


def list_objects():
    return [
        obj.object_name
        for obj in cluster.minio_client.list_objects(
            cluster.minio_bucket, DISK, recursive=True
        )
    ]


def event(name):
    return int(
        node.query(f"SELECT value FROM system.events WHERE event = '{name}'")
        or 0
    )


def test_blob_killer_backs_off_on_slow_down(broken_s3):
    # Full part storage keeps every file of a part in its own blob: enough blobs for the load to walk down
    # to the floor and back up before the queue drains.
    node.query(
        f"CREATE TABLE t (a UInt64, b String) ENGINE = MergeTree ORDER BY a "
        f"SETTINGS disk = '{DISK}', min_bytes_for_full_part_storage_on_object_storage = 0"
    )
    for _ in range(10):
        node.query("INSERT INTO t SELECT number, randomString(100) FROM numbers(1000)")
    assert len(list_objects()) > 64

    # The mock answers the next `SLOW_DOWN_COUNT` delete requests with `SlowDown`, then lets them through.
    broken_s3.setup_at_object_delete(count=SLOW_DOWN_COUNT, action="slow_down")
    node.query("DROP TABLE t SYNC")

    for _ in range(120):
        if not list_objects():
            break
        time.sleep(1)
    assert list_objects() == []

    # Every injected error reached the blob killer as a failed task: the S3 client did not retry the request
    # (a retry would have consumed the next injected error and the task would have succeeded).
    assert event("BlobKillerThreadSlowDownTasks") == SLOW_DOWN_COUNT
    slow_down_rounds = event("BlobKillerThreadSlowDownRounds")
    assert slow_down_rounds >= 4
    # The load walked down to the floor: 2 x 4, 1 x 4, 1 x 2, 1 x 1.
    for batch, blobs, threads in [(8, 4, 2), (4, 4, 1), (2, 2, 1), (1, 1, 1)]:
        assert node.contains_in_log(
            f"cleanup round parameters: batch {batch}, blobs in task {blobs}, threads {threads}"
        )
    # Every slowed down round but the first ran under the limit, then five clean rounds doubled the load back:
    # 1 x 1, 1 x 2, 1 x 4, 2 x 4, 4 x 4, after which the limit was lifted.
    assert event("BlobKillerThreadReducedLoadRounds") == slow_down_rounds + 4
    # A throttled `DeleteObjects` must not be mistaken for an unsupported one.
    assert not node.contains_in_log("Retrying with plain DeleteObject")


# Huawei OBS throttles with `GetQosTokenException`, a code the AWS SDK does not know: the HTTP status decides.
@pytest.mark.parametrize("status", [503, 429])
def test_blob_killer_backs_off_on_unknown_code(broken_s3, status):
    node.query(
        f"CREATE TABLE t_unknown (a UInt64, b String) ENGINE = MergeTree ORDER BY a "
        f"SETTINGS disk = '{DISK}', min_bytes_for_full_part_storage_on_object_storage = 0"
    )
    for _ in range(10):
        node.query(
            "INSERT INTO t_unknown SELECT number, randomString(100) FROM numbers(1000)"
        )

    slow_down_tasks = event("BlobKillerThreadSlowDownTasks")
    reduced_load_rounds = event("BlobKillerThreadReducedLoadRounds")
    broken_s3.setup_at_object_delete(
        count=SLOW_DOWN_COUNT,
        action="slow_down",
        action_args=["GetQosTokenException", str(status)],
    )
    node.query("DROP TABLE t_unknown SYNC")

    for _ in range(120):
        if not list_objects():
            break
        time.sleep(1)
    assert list_objects() == []

    assert event("BlobKillerThreadSlowDownTasks") - slow_down_tasks == SLOW_DOWN_COUNT
    assert event("BlobKillerThreadReducedLoadRounds") > reduced_load_rounds
