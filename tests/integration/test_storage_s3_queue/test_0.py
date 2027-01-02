import concurrent.futures
import io
import json
import logging
import random
import time
from datetime import datetime, timezone

import boto3
import pytest
from minio.commonconfig import ENABLED, Tags
from minio.credentials import StaticProvider
from minio.minioadmin import MinioAdmin
from minio.versioningconfig import VersioningConfig

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    generate_random_files,
    put_s3_file_content,
    put_azure_file_content,
    count_minio_objects,
    count_azurite_blobs,
    recreate_minio_bucket,
    recreate_azurite_container,
    create_table,
    create_mv,
    generate_random_string,
)

AVAILABLE_MODES = ["unordered", "ordered", "exclusive"]
AUXILIARY_ZOOKEEPER_NAME = "zookeeper2"


@pytest.fixture(autouse=True)
def s3_queue_setup_teardown(started_cluster):
    instance = started_cluster.instances["instance"]
    instance.query("DROP DATABASE IF EXISTS default; CREATE DATABASE default;")

    minio = started_cluster.minio_client
    objects = list(minio.list_objects(started_cluster.minio_bucket, recursive=True))
    for obj in objects:
        minio.remove_object(started_cluster.minio_bucket, obj.object_name)

    container_client = started_cluster.blob_service_client.get_container_client(
        started_cluster.azurite_container
    )

    if container_client.exists():
        blob_names = [b.name for b in container_client.list_blobs()]
        logging.debug(f"Deleting blobs: {blob_names}")
        for b in blob_names:
            container_client.delete_blob(b)

    yield  # run test


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "instance",
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml",
                "configs/keeper_retries.xml",
            ],
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/disable_insertion.xml",
                "configs/s3_multipart_copy.xml",
            ],
            stay_alive=True,
        )

        cluster.add_instance(
            "instance_no_keeper_fault_injection",
            user_configs=[
                "configs/users.xml",
            ],
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/filesystem_cache.xml",
            ],
            stay_alive=True,
        )

        cluster.add_instance(
            "instance_old",
            with_zookeeper=True,
            image="clickhouse/clickhouse-server",
            # A release that is no longer supported, so it never gets the source hash in a backport.
            tag="26.7",
            with_installed_binary=True,
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


def wait_for_queue_log_rows(node, engine_name, table_name, keeper_path, expected, timeout=60):
    """Wait until the queue log and the metadata cache report `expected` processed rows, and return the counts.

    `ObjectStorageQueueSource::appendLogElement` is called from `finalizeCommit`, that is, only after the
    rows have already been committed to the materialized view target. So a row count that has reached its
    final value in the destination table does not imply that the log entries exist yet, and a `SYSTEM FLUSH
    LOGS` issued right after it can flush an empty queue: the caller must poll rather than assert once.
    """
    if engine_name == "S3Queue":
        system_tables = ["s3queue_log", "s3queue_metadata_cache"]
    else:
        system_tables = ["azure_queue_log", "azure_queue_metadata_cache"]

    def counts():
        node.query("SYSTEM FLUSH LOGS")
        result = {}
        for table in system_tables:
            if table.endswith("_log"):
                condition = f"table = '{table_name}'"
            else:
                condition = f"zookeeper_path = '{keeper_path}'"
            result[table] = int(
                node.query(f"SELECT sum(rows_processed) FROM system.{table} WHERE {condition}")
            )
        return result

    deadline = time.monotonic() + timeout
    current = counts()
    while any(count != expected for count in current.values()) and time.monotonic() < deadline:
        time.sleep(0.5)
        current = counts()
    return current


@pytest.mark.parametrize("mode", ["unordered", "ordered", "exclusive"])
@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_delete_after_processing(started_cluster, mode, engine_name):
    node = started_cluster.instances["instance"]
    table_name = (
        f"delete_after_processing_{mode}_{engine_name}_{generate_random_string()}"
    )
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    files_num = 5
    row_num = 10
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    if engine_name == "S3Queue":
        storage = "s3"
    else:
        storage = "azure"

    total_values = generate_random_files(
        started_cluster, files_path, files_num, row_num=row_num, storage=storage
    )
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={"keeper_path": keeper_path},
        engine_name=engine_name,
        after_processing="delete",
    )
    create_mv(node, table_name, dst_table_name)

    expected_count = files_num * row_num
    for _ in range(100):
        count = int(node.query(f"SELECT count() FROM {dst_table_name}"))
        print(f"{count}/{expected_count}")
        if count == expected_count:
            break
        time.sleep(1)

    assert int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count
    assert int(node.query(f"SELECT uniq(_path) FROM {dst_table_name}")) == files_num
    assert [
        list(map(int, l.split()))
        for l in node.query(
            f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3"
        ).splitlines()
    ] == sorted(total_values, key=lambda x: (x[0], x[1], x[2]))

    counts = wait_for_queue_log_rows(
        node, engine_name, table_name, keeper_path, files_num * row_num
    )
    for table, count in counts.items():
        assert count == files_num * row_num, (
            f"rows_processed mismatch in system.{table}: {count} != {files_num * row_num}"
        )

    if engine_name == "S3Queue":
        object_count = count_minio_objects(started_cluster, started_cluster.minio_bucket, files_path)
        assert object_count == 0, f"objects left: {object_count}"
    else:
        blob_count = count_azurite_blobs(started_cluster, started_cluster.azurite_container, files_path)
        assert blob_count == 0, f"blobs left: {blob_count}"


def test_delete_after_processing_failure_not_counted(started_cluster):
    # A failed after-processing DELETE must not be reported as a successful removal:
    # the objects should be left behind in the bucket and the
    # ObjectStorageQueueRemovedObjects profile event must not move.
    node = started_cluster.instances["instance"]
    table_name = f"delete_after_processing_failure_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    files_num = 5
    row_num = 10
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    generate_random_files(
        started_cluster, files_path, files_num, row_num=row_num, storage="s3"
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            # Do not retry the after-processing delete, the failpoint fails it anyway.
            "after_processing_retries": 0,
        },
        engine_name="S3Queue",
        after_processing="delete",
    )

    def removed_objects():
        node.query("SYSTEM FLUSH LOGS")
        return int(
            node.query(
                "SELECT value FROM system.events "
                "WHERE name = 'ObjectStorageQueueRemovedObjects' "
                "SETTINGS system_events_show_zero_values = 1"
            )
        )

    removed_before = removed_objects()

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_delete")
    try:
        create_mv(node, table_name, dst_table_name)

        expected_count = files_num * row_num
        for _ in range(100):
            if (
                int(node.query(f"SELECT count() FROM {dst_table_name}"))
                == expected_count
            ):
                break
            time.sleep(1)

        # The files are processed into the destination table ...
        assert (
            int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count
        )
        # ... but the after-processing delete fails, so the objects are left behind.
        assert (
            count_minio_objects(
                started_cluster, started_cluster.minio_bucket, files_path
            )
            == files_num
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_delete")

    # The failed delete must not have been reported as a successful removal.
    assert removed_objects() == removed_before


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_tag_after_processing(started_cluster, engine_name):
    mode = "ordered"
    node = started_cluster.instances["instance"]
    table_name = (
        f"tag_after_processing_{mode}_{engine_name}_{generate_random_string()}"
    )
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    files_num = 5
    row_num = 10
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    if engine_name == "S3Queue":
        storage = "s3"
    else:
        storage = "azure"

    total_values = generate_random_files(
        started_cluster, files_path, files_num, row_num=row_num, storage=storage
    )
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={
            "after_processing_tag_key": "ch_processed",
            "after_processing_tag_value": "yes",
            "keeper_path": keeper_path
        },
        engine_name=engine_name,
        after_processing="tag",
    )
    create_mv(node, table_name, dst_table_name)

    expected_count = files_num * row_num
    for _ in range(100):
        count = int(node.query(f"SELECT count() FROM {dst_table_name}"))
        print(f"{count}/{expected_count}")
        if count == expected_count:
            break
        time.sleep(1)

    assert int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count
    assert int(node.query(f"SELECT uniq(_path) FROM {dst_table_name}")) == files_num
    assert [
        list(map(int, l.split()))
        for l in node.query(
            f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3"
        ).splitlines()
    ] == sorted(total_values, key=lambda x: (x[0], x[1], x[2]))

    counts = wait_for_queue_log_rows(
        node, engine_name, table_name, keeper_path, files_num * row_num
    )
    for table, count in counts.items():
        assert count == files_num * row_num, (
            f"rows_processed mismatch in system.{table}: {count} != {files_num * row_num}"
        )

    if engine_name == "S3Queue":
        minio = started_cluster.minio_client
        objects_iterator = minio.list_objects(
            started_cluster.minio_bucket,
            prefix=files_path,
            recursive=True)
        object_count = 0

        for object_item in objects_iterator:
            object_count += 1
            object_tags = minio.get_object_tags(started_cluster.minio_bucket, object_item.object_name)
            assert object_tags["ch_processed"] == "yes", f"object {object_item.object_name} has no tag"

        assert object_count == files_num, f"object count mismatch: {object_count} != {files_num}"
    else:
        client = started_cluster.blob_service_client.get_container_client(
            started_cluster.azurite_container
        )
        blob_names_iterator = client.list_blob_names(name_starts_with=files_path)
        blob_count = 0

        for blob_name in blob_names_iterator:
            blob_count += 1
            blob_client = client.get_blob_client(blob_name)
            blob_tags = blob_client.get_blob_tags()
            assert blob_tags["ch_processed"] == "yes", f"blob {blob_name} has no tag"

        assert blob_count == files_num, f"blob count mismatch: {blob_count} != {files_num}"


def wait_for_object_counts(count_objects, started_cluster, expected, timeout=60):
    """Wait until every `(bucket, prefix): count` entry of `expected` holds, and return the counts.

    The after-processing move is executed by `StorageObjectStorageQueue::postProcess`, which runs
    only after the rows have been committed to the materialized view target. So a row count that
    has already reached its final value does not imply the objects have been moved yet: the caller
    must poll the object storage rather than assert on it once.
    """
    def counts():
        return {key: count_objects(started_cluster, *key) for key in expected}

    deadline = time.monotonic() + timeout
    current = counts()
    while current != expected and time.monotonic() < deadline:
        time.sleep(0.1)
        current = counts()
    return current


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
@pytest.mark.parametrize("move_to", ["same_bucket", "another_bucket"])
def test_move_after_processing(started_cluster, engine_name, move_to):
    mode = "unordered"
    node = started_cluster.instances["instance"]
    token = generate_random_string()
    table_name = (
        f"move_after_processing_{mode}_{engine_name}_{token}"
    )
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_move_to_prefix"
    processed_bucket = f"{token}-move-to-bucket" if move_to == "another_bucket" else None
    files_num = 5
    row_num = 10
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    if engine_name == "S3Queue":
        storage = "s3"
    else:
        storage = "azure"

    total_values = generate_random_files(
        started_cluster, files_path, files_num, row_num=row_num, storage=storage
    )

    if move_to == "another_bucket":
        if engine_name == "S3Queue":
            recreate_minio_bucket(started_cluster, processed_bucket)
        else:
            recreate_azurite_container(started_cluster, processed_bucket)

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={ "keeper_path": keeper_path },
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=processed_bucket,
    )
    create_mv(node, table_name, dst_table_name)

    expected_count = files_num * row_num
    for _ in range(100):
        count = int(node.query(f"SELECT count() FROM {dst_table_name}"))
        print(f"{count}/{expected_count}")
        if count == expected_count:
            break
        time.sleep(1)

    assert int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count
    assert int(node.query(f"SELECT uniq(_path) FROM {dst_table_name}")) == files_num
    assert [
        list(map(int, l.split()))
        for l in node.query(
            f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3"
        ).splitlines()
    ] == sorted(total_values, key=lambda x: (x[0], x[1], x[2]))

    counts = wait_for_queue_log_rows(
        node, engine_name, table_name, keeper_path, files_num * row_num
    )
    for table, count in counts.items():
        assert count == files_num * row_num, (
            f"rows_processed mismatch in system.{table}: {count} != {files_num * row_num}"
        )

    if engine_name == "S3Queue":
        src_bucket = started_cluster.minio_bucket
        count_objects = count_minio_objects
    else:
        src_bucket = started_cluster.azurite_container
        count_objects = count_azurite_blobs

    dst_bucket = processed_bucket if move_to == "another_bucket" else src_bucket

    expected_counts = {
        (dst_bucket, processed_prefix): files_num,
        (src_bucket, files_path): 0,
    }
    counts = wait_for_object_counts(count_objects, started_cluster, expected_counts)
    assert counts[(dst_bucket, processed_prefix)] == files_num, (
        f"moved object count mismatch: {counts[(dst_bucket, processed_prefix)]} != {files_num}"
    )
    assert counts[(src_bucket, files_path)] == 0, (
        f"objects left: {counts[(src_bucket, files_path)]}"
    )

    node.query("SYSTEM FLUSH LOGS blob_storage_log")
    # A prefixed move must not overwrite, so on both storages it is a read and an upload, not a native copy.
    moved = node.query(
        "SELECT uniqExact(remote_path) FROM system.blob_storage_log "
        f"WHERE event_type = 'Upload' AND error_code = 0 AND bucket = '{dst_bucket}' AND remote_path LIKE '{processed_prefix}%'"
    )
    assert int(moved) == files_num, f"blob_storage_log rows for moved objects: {moved.strip()} != {files_num}"


def wait_until(condition, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return
        time.sleep(0.1)
    assert condition()


def move_collisions(node):
    return int(
        node.query(
            "SELECT value FROM system.events "
            "WHERE name = 'ObjectStorageQueueMoveCollisions' "
            "SETTINGS system_events_show_zero_values = 1"
        )
    )


def move_source_rewrites(node):
    return int(
        node.query(
            "SELECT value FROM system.events "
            "WHERE name = 'ObjectStorageQueueMoveSourceRewritten' "
            "SETTINGS system_events_show_zero_values = 1"
        )
    )


def moved_objects(node):
    return int(
        node.query(
            "SELECT value FROM system.events "
            "WHERE name = 'ObjectStorageQueueMovedObjects' "
            "SETTINGS system_events_show_zero_values = 1"
        )
    )


PAUSE_AFTER_MOVE_COPY_FAILPOINT = "object_storage_queue_pause_after_move_copy"


def wait_failpoint_paused(node, failpoint, timeout=60):
    """Block until a background thread parks at `failpoint`.

    `SYSTEM WAIT FAILPOINT ... PAUSE` blocks, so it runs on a worker thread: a failpoint that is
    never reached must fail the test rather than hang it."""
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(node.query, f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
    done, _ = concurrent.futures.wait([future], timeout=timeout)
    if not done:
        pool.shutdown(wait=False, cancel_futures=True)
        raise AssertionError(f"failpoint {failpoint} was not reached within {timeout}s")
    pool.shutdown(wait=False)
    future.result()


def read_s3_object(cluster, bucket, key):
    response = cluster.minio_client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def move_counts(cluster, engine_name, destination, source_prefix, destination_prefix):
    if engine_name == "S3Queue":
        source = cluster.minio_bucket
        destination = destination or source
        return (
            count_minio_objects(cluster, destination, destination_prefix),
            count_minio_objects(cluster, source, source_prefix),
        )

    source = cluster.azurite_container
    destination = destination or source
    return (
        count_azurite_blobs(cluster, destination, destination_prefix),
        count_azurite_blobs(cluster, source, source_prefix),
    )


def test_move_after_processing_basename_collision(started_cluster):
    node = started_cluster.instances["instance"]
    token = generate_random_string()
    table_name = f"move_collision_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_data = {
        f"{files_path}/a/part.csv": b"1,2,3\n",
        f"{files_path}/b/part.csv": b"4,5,6\n",
    }
    collisions_before = move_collisions(node)

    for key, data in source_data.items():
        put_s3_file_content(started_cluster, key, data)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": f"/clickhouse/{table_name}"},
        after_processing="move",
        move_to_prefix=processed_prefix,
        hive_partitioning_path="*/",
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 2)
    # `(1, 1)` already holds once the first file is moved, before the second one is post-processed.
    wait_until(lambda: move_collisions(node) > collisions_before)
    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (1, 1)
    )

    remaining = []
    for prefix in (processed_prefix, files_path):
        for obj in started_cluster.minio_client.list_objects(
            started_cluster.minio_bucket, prefix=prefix, recursive=True
        ):
            remaining.append(
                read_s3_object(
                    started_cluster, started_cluster.minio_bucket, obj.object_name
                )
            )
    assert sorted(remaining) == sorted(source_data.values())


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
@pytest.mark.parametrize("external_destination", [False, True])
def test_move_after_processing_existing_destination(
    started_cluster, engine_name, external_destination
):
    """A foreign destination must remain unchanged and the source must survive."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_existing_{engine_name}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    destination = f"{token}-destination" if external_destination else None
    source_key = f"{files_path}/a/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    sentinel = b"9,9,9\n"
    is_s3 = engine_name == "S3Queue"
    collisions_before = move_collisions(node)

    if destination:
        if is_s3:
            recreate_minio_bucket(started_cluster, destination)
        else:
            recreate_azurite_container(started_cluster, destination)

    if is_s3:
        put_s3_file_content(started_cluster, source_key, b"1,2,3\n")
        put_s3_file_content(
            started_cluster, destination_key, sentinel, bucket=destination
        )
    else:
        put_azure_file_content(started_cluster, source_key, b"1,2,3\n")
        put_azure_file_content(
            started_cluster, destination_key, sentinel, bucket=destination
        )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": f"/clickhouse/{table_name}"},
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination,
        hive_partitioning_path="*/",
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1)
    # `(1, 1)` holds before processing starts, and the row is visible before post-processing runs.
    wait_until(lambda: move_collisions(node) > collisions_before)
    wait_until(
        lambda: move_counts(
            started_cluster, engine_name, destination, files_path, processed_prefix
        )
        == (1, 1)
    )

    if is_s3:
        data = read_s3_object(
            started_cluster,
            destination or started_cluster.minio_bucket,
            destination_key,
        )
    else:
        client = started_cluster.blob_service_client.get_blob_client(
            destination or started_cluster.azurite_container, destination_key
        )
        data = client.download_blob().readall()
    assert data == sentinel


@pytest.mark.parametrize("external_destination", [False, True])
@pytest.mark.parametrize("preserve_tags", [False, True])
def test_move_after_processing_preserves_s3_properties(
    started_cluster, external_destination, preserve_tags
):
    """Guarded S3 moves preserve metadata and headers, and optionally tags."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_properties_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    destination = f"{token}-destination" if external_destination else None
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    expires = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    if destination:
        recreate_minio_bucket(started_cluster, destination)

    client.put_object(
        Bucket=started_cluster.minio_bucket,
        Key=source_key,
        Body=b"1,2,3\n",
        ContentType="text/csv",
        Expires=expires,
        Metadata={"owner": "queue"},
        Tagging="classification=sensitive&team=data%20platform",
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"/clickhouse/{table_name}",
            "after_processing_move_preserve_tags": int(preserve_tags),
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", destination, files_path, processed_prefix
        )
        == (1, 0)
    )
    destination = destination or started_cluster.minio_bucket
    head = client.head_object(Bucket=destination, Key=destination_key)
    assert head["ContentType"] == "text/csv"
    assert head["Expires"] == expires
    assert head["Metadata"]["owner"] == "queue"

    tags = {
        item["Key"]: item["Value"]
        for item in client.get_object_tagging(Bucket=destination, Key=destination_key)[
            "TagSet"
        ]
    }
    expected_tags = (
        {"classification": "sensitive", "team": "data platform"}
        if preserve_tags
        else {}
    )
    assert tags == expected_tags


@pytest.mark.parametrize("preserve_tags", [False, True])
def test_buffered_move_with_other_keys_preserves_s3_properties(
    started_cluster, preserve_tags
):
    """A move that preserves the path needs no guard, but with other valid keys it cannot use `CopyObject`
    and uploads the object again, so it has to restate the metadata, the headers and optionally the tags."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"buffered_move_properties_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    destination = f"{token}-destination"
    source_key = f"{files_path}/part.csv"
    expires = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    recreate_minio_bucket(started_cluster, destination)

    move_access_key = f"mover{token}"
    move_secret_key = f"mover-secret-{token}"
    admin = MinioAdmin(
        endpoint=f"{started_cluster.minio_ip}:{started_cluster.minio_port}",
        credentials=StaticProvider(
            started_cluster.minio_access_key, started_cluster.minio_secret_key
        ),
        secure=False,
    )
    admin.user_add(move_access_key, move_secret_key)
    admin.attach_policy(["readwrite"], user=move_access_key)

    client.put_object(
        Bucket=started_cluster.minio_bucket,
        Key=source_key,
        Body=b"1,2,3\n",
        ContentType="text/csv",
        Expires=expires,
        Metadata={"owner": "queue"},
        Tagging="classification=sensitive&team=data%20platform",
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"/clickhouse/{table_name}",
            "after_processing_move_preserve_tags": int(preserve_tags),
            "after_processing_move_access_key_id": move_access_key,
            "after_processing_move_secret_access_key": move_secret_key,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination,
        preserve_move_path=True,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", destination, files_path, processed_prefix
        )
        == (1, 0)
    )
    destination_key = next(
        obj.object_name
        for obj in started_cluster.minio_client.list_objects(
            destination, prefix=processed_prefix, recursive=True
        )
    )
    assert destination_key.endswith(source_key)
    head = client.head_object(Bucket=destination, Key=destination_key)
    assert head["ContentType"] == "text/csv"
    assert head["Expires"] == expires
    assert head["Metadata"] == {"owner": "queue"}

    tags = {
        item["Key"]: item["Value"]
        for item in client.get_object_tagging(Bucket=destination, Key=destination_key)[
            "TagSet"
        ]
    }
    expected_tags = (
        {"classification": "sensitive", "team": "data platform"}
        if preserve_tags
        else {}
    )
    assert tags == expected_tags


# Paths under `move_no_native_copy_` are uploaded again and paths under `move_multipart_` are copied with a
# multipart copy (configs/s3_multipart_copy.xml), so neither of them is a `CopyObject`.
@pytest.mark.parametrize("table_prefix", ["move_no_native_copy", "move_multipart"])
def test_unguarded_move_without_copy_object_preserves_s3_properties(
    started_cluster, table_prefix
):
    """A move that preserves the path needs no guard, and with the keys of the source it is allowed the native
    copy. But only `CopyObject` carries the properties of the source for free: with the native copy disabled for
    the endpoint the object is uploaded again, and above `max_single_operation_copy_size` it is copied by parts
    into a new multipart upload. Both have to restate the metadata, the headers and the tags."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"{table_prefix}_properties_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    expires = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    client.put_object(
        Bucket=started_cluster.minio_bucket,
        Key=source_key,
        Body=b"1,2,3\n",
        ContentType="text/csv",
        Expires=expires,
        Metadata={"owner": "queue"},
        Tagging="classification=sensitive&team=data%20platform",
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"/clickhouse/{table_name}",
            "after_processing_move_preserve_tags": 1,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
        preserve_move_path=True,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (1, 0)
    )
    destination = started_cluster.minio_bucket
    destination_key = next(
        obj.object_name
        for obj in started_cluster.minio_client.list_objects(
            destination, prefix=processed_prefix, recursive=True
        )
    )
    assert destination_key.endswith(source_key)
    head = client.head_object(Bucket=destination, Key=destination_key)
    assert head["ContentType"] == "text/csv"
    assert head["Expires"] == expires
    assert head["Metadata"]["owner"] == "queue"

    tags = {
        item["Key"]: item["Value"]
        for item in client.get_object_tagging(Bucket=destination, Key=destination_key)[
            "TagSet"
        ]
    }
    assert tags == {"classification": "sensitive", "team": "data platform"}



PAUSE_BEFORE_TAGS_OF_GENERATION_FAILPOINT = "s3_pause_before_get_object_tags_of_generation"


def test_unguarded_move_does_not_mix_the_tags_of_a_rewritten_source(started_cluster):
    """With the native copy disabled the object is uploaded again: its bytes are read first, and its tags are
    read only when the upload request is filled. `GetObjectTagging` cannot be pinned to an `ETag`, so on an
    unversioned bucket a source replaced in between would give the bytes of one generation the tags of
    another. The move has to notice it and publish nothing, so the replacement is ingested and moved whole."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_no_native_copy_mixed_tags_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    bucket = started_cluster.minio_bucket
    rewritten = b"7,8,9\n"
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    client.put_object(
        Bucket=bucket, Key=source_key, Body=b"1,2,3\n", Tagging="generation=first"
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"/clickhouse/{table_name}",
            "after_processing_move_preserve_tags": 1,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
        preserve_move_path=True,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_TAGS_OF_GENERATION_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_TAGS_OF_GENERATION_FAILPOINT)
        # The bytes of the first generation are buffered and its tags are not read yet.
        client.put_object(
            Bucket=bucket, Key=source_key, Body=rewritten, Tagging="generation=second"
        )
        assert count_minio_objects(started_cluster, bucket, processed_prefix) == 0
    finally:
        node.query(
            f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_TAGS_OF_GENERATION_FAILPOINT}"
        )

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (1, 0)
    )
    destination_key = next(
        obj.object_name
        for obj in started_cluster.minio_client.list_objects(
            bucket, prefix=processed_prefix, recursive=True
        )
    )
    # Nothing was published from the first generation: the archive is the replacement, bytes and tags alike.
    assert read_s3_object(started_cluster, bucket, destination_key) == rewritten
    tags = {
        item["Key"]: item["Value"]
        for item in client.get_object_tagging(Bucket=bucket, Key=destination_key)[
            "TagSet"
        ]
    }
    assert tags == {"generation": "second"}


def test_move_preserve_tags_setting(started_cluster):
    node = started_cluster.instances["instance"]
    token = generate_random_string()
    table_name = f"move_tags_setting_{token}"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        f"{table_name}_data",
        additional_settings={"after_processing_move_preserve_tags": 1},
        after_processing="move",
        move_to_prefix=f"{token}_moved",
    )
    assert (
        node.query(
            f"SELECT alterable FROM system.s3_queue_settings "
            f"WHERE table = '{table_name}' "
            "AND name = 'after_processing_move_preserve_tags'"
        ).strip()
        == "1"
    )
    node.query(
        f"ALTER TABLE {table_name} MODIFY SETTING "
        "after_processing_move_preserve_tags = 0"
    )
    assert (
        node.query(
            f"SELECT value FROM system.s3_queue_settings "
            f"WHERE table = '{table_name}' "
            "AND name = 'after_processing_move_preserve_tags'"
        ).strip()
        == "false"
    )

    # EXCLUSIVE has its own allowlist: an operator who hits a missing `s3:GetObjectTagging`
    # permission must be able to turn the setting off there too.
    exclusive_table = f"{table_name}_exclusive"
    create_table(
        started_cluster,
        node,
        exclusive_table,
        "exclusive",
        f"{exclusive_table}_data",
        additional_settings={"after_processing_move_preserve_tags": 1},
        after_processing="move",
        move_to_prefix=f"{token}_moved_exclusive",
    )
    assert (
        node.query(
            f"SELECT alterable FROM system.s3_queue_settings "
            f"WHERE table = '{exclusive_table}' "
            "AND name = 'after_processing_move_preserve_tags'"
        ).strip()
        == "1"
    )
    node.query(
        f"ALTER TABLE {exclusive_table} MODIFY SETTING "
        "after_processing_move_preserve_tags = 0"
    )
    assert (
        node.query(
            f"SELECT value FROM system.s3_queue_settings "
            f"WHERE table = '{exclusive_table}' "
            "AND name = 'after_processing_move_preserve_tags'"
        ).strip()
        == "false"
    )

    azure_table = f"{table_name}_azure"
    create_table(
        started_cluster,
        node,
        azure_table,
        "unordered",
        f"{azure_table}_data",
        engine_name="AzureQueue",
    )
    assert (
        node.query(
            f"SELECT alterable FROM system.azure_queue_settings "
            f"WHERE table = '{azure_table}' "
            "AND name = 'after_processing_move_preserve_tags'"
        ).strip()
        == "0"
    )
    alter_error = node.query_and_get_error(
        f"ALTER TABLE {azure_table} MODIFY SETTING "
        "after_processing_move_preserve_tags = 1"
    )
    assert "after_processing_move_preserve_tags" in alter_error

    error = create_table(
        started_cluster,
        node,
        f"{azure_table}_invalid",
        "unordered",
        f"{azure_table}_data",
        additional_settings={"after_processing_move_preserve_tags": 1},
        engine_name="AzureQueue",
        expect_error=True,
    )
    assert "after_processing_move_preserve_tags" in error
    assert "only for S3" in error


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
@pytest.mark.parametrize("external_destination", [False, True])
def test_move_retry_recognizes_committed_copy(
    started_cluster, engine_name, external_destination
):
    """A retry must remove the source after its guarded copy already committed."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_retry_{engine_name}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    destination = f"{token}-destination" if external_destination else None
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    is_s3 = engine_name == "S3Queue"

    if destination:
        if is_s3:
            recreate_minio_bucket(started_cluster, destination)
        else:
            recreate_azurite_container(started_cluster, destination)

    if is_s3:
        put_s3_file_content(started_cluster, source_key, b"1,2,3\n")
    else:
        blob = started_cluster.blob_service_client.get_blob_client(
            started_cluster.azurite_container, source_key
        )
        blob.upload_blob(
            io.BytesIO(b"1,2,3\n"),
            "BlockBlob",
            6,
            metadata={"owner": "queue"},
        )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"after_processing_retries": 2},
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination,
    )

    # The destination the retry finds is the copy the interrupted attempt committed, not another
    # object's: recognizing it is what must not be counted as a collision.
    collisions_before = move_collisions(node)

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_move_copy")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_until(
            lambda: move_counts(
                started_cluster,
                engine_name,
                destination,
                files_path,
                processed_prefix,
            )
            == (1, 0)
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_move_copy")

    assert move_collisions(node) == collisions_before

    if not is_s3:
        metadata = (
            started_cluster.blob_service_client.get_blob_client(
                destination or started_cluster.azurite_container, destination_key
            )
            .get_blob_properties()
            .metadata
        )
        assert metadata["owner"] == "queue"


PAUSE_BEFORE_POST_PROCESS_FAILPOINT = "object_storage_queue_pause_before_post_process"
PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT = (
    "object_storage_queue_pause_after_move_source_lookup"
)
PAUSE_AFTER_COMMIT_FAILPOINT = "object_storage_queue_pause_after_commit"
PAUSE_AFTER_LISTING_FAILPOINT = "object_storage_queue_pause_after_listing"
PAUSE_BEFORE_TAGS_FETCH_FAILPOINT = "object_storage_queue_pause_before_tags_fetch"
PAUSE_AFTER_TAGS_FETCH_FAILPOINT = "object_storage_queue_pause_after_tags_fetch"
PAUSE_BETWEEN_HEAD_AND_TAGGING_FAILPOINT = (
    "s3_pause_between_head_object_and_get_object_tagging"
)


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_move_of_a_non_ascii_name(started_cluster, engine_name):
    """Azure refuses non-ASCII metadata and S3 returns it encoded, so the source path that a
    flattening move stamps on its copy is percent-encoded."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_non_ascii_{engine_name}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/日本語.csv"
    destination_key = f"{processed_prefix}/日本語.csv"
    is_s3 = engine_name == "S3Queue"

    if is_s3:
        put_s3_file_content(started_cluster, source_key, b"1,2,3\n")
    else:
        put_azure_file_content(started_cluster, source_key, b"1,2,3\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, engine_name, None, files_path, processed_prefix
        )
        == (1, 0),
        timeout=60,
    )
    assert int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1
    if is_s3:
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
            aws_access_key_id=started_cluster.minio_access_key,
            aws_secret_access_key=started_cluster.minio_secret_key,
        )
        stamped = client.head_object(
            Bucket=started_cluster.minio_bucket, Key=destination_key
        )["Metadata"]
    else:
        stamped = (
            started_cluster.blob_service_client.get_blob_client(
                started_cluster.azurite_container, destination_key
            )
            .get_blob_properties()
            .metadata
        )
    # The token covers the path, so no non-ASCII value is stamped.
    assert "clickhouse_move_token" in stamped
    assert all(value.isascii() for value in stamped.values())


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_move_fresh_attempt_recognizes_committed_copy(started_cluster, engine_name):
    """A fresh attempt after a crash must finish the move whose guarded copy already committed:
    only a restart-stable proof of ownership can let it recognize that copy."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_fresh_attempt_{engine_name}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    is_s3 = engine_name == "S3Queue"

    if is_s3:
        put_s3_file_content(started_cluster, source_key, data)
    else:
        put_azure_file_content(started_cluster, source_key, data)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            # The crashed attempt leaves its processing node behind; it must expire quickly
            # for the file to be picked up again.
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 10,
            "cleanup_interval_min_ms": 100,
            "cleanup_interval_max_ms": 500,
        },
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_COPY_FAILPOINT)
        # The copy is committed, the delete has not run and nothing reached Keeper yet. Crash
        # here: the next attempt starts from scratch and finds the destination taken by this copy.
        assert move_counts(
            started_cluster, engine_name, None, files_path, processed_prefix
        ) == (1, 1)
        node.restart_clickhouse(kill=True)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")

    # The restarted server caches `Processing` for the file while the crashed attempt's node still exists;
    # that outlives the node, so re-attach once the ttl cleanup has reaped it.
    processing_path = f"/clickhouse/test_{table_name}/processing"
    wait_until(
        lambda: node.query(
            f"SELECT count() FROM system.zookeeper WHERE path = '{processing_path}'"
        ).strip()
        == "0",
        timeout=60,
    )
    node.query(f"DETACH TABLE {table_name}")
    node.query(f"ATTACH TABLE {table_name}")

    wait_until(
        lambda: move_counts(
            started_cluster, engine_name, None, files_path, processed_prefix
        )
        == (1, 0),
        timeout=120,
    )
    # The counters restarted with the server: the fresh attempt must not have reported the
    # destination as foreign, nor refused to remove the source.
    assert move_collisions(node) == 0
    assert move_source_rewrites(node) == 0
    if is_s3:
        moved = read_s3_object(
            started_cluster, started_cluster.minio_bucket, destination_key
        )
    else:
        moved = (
            started_cluster.blob_service_client.get_blob_client(
                started_cluster.azurite_container, destination_key
            )
            .download_blob()
            .readall()
        )
    assert moved == data


@pytest.mark.parametrize("mode", ["unordered", "exclusive"])
@pytest.mark.parametrize("versioned", [False, True], ids=["unversioned", "versioned"])
def test_move_fails_closed_when_source_rewritten_before_post_processing(
    started_cluster, versioned, mode
):
    """A source rewritten after its rows were read, before the move inspects it, must not be moved
    as if the newer generation had been ingested. The batch is refused, so the file is read again
    and the newer generation is ingested too, rather than being moved away unread."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_rewritten_before_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    processed = b"1,2,3\n"
    rewritten = b"7,8,9\n"
    client = started_cluster.minio_client
    bucket = started_cluster.minio_bucket
    if versioned:
        bucket = f"versioned-{token}"
        client.make_bucket(bucket)
        client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    put_s3_file_content(started_cluster, source_key, processed, bucket=bucket)

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )
    rewrites_before = move_source_rewrites(node)
    collisions_before = move_collisions(node)

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The rows are read and inserted; the move has not looked at the source yet.
        put_s3_file_content(started_cluster, source_key, rewritten, bucket=bucket)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # The move is refused while the source is not the generation that was ingested.
    wait_until(lambda: move_source_rewrites(node) > rewrites_before)
    assert move_collisions(node) == collisions_before

    # The refusal did not commit the file, so the newer generation is read on a later attempt and
    # the object is then moved as itself. Nothing is moved away unread, and nothing is lost.
    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "1\t2\t3\n7\t8\t9\n",
        timeout=90,
    )
    wait_until(
        lambda: count_minio_objects(started_cluster, bucket, processed_prefix) == 1,
        timeout=90,
    )
    # The archive holds the generation that was read last, not the one the refused move saw.
    assert (
        read_s3_object(started_cluster, bucket, f"{processed_prefix}/part.csv")
        == rewritten
    )


def test_move_collision_does_not_hide_a_rewritten_source(started_cluster):
    """The in-batch collision shortcut must not skip the generation check: a colliding source that
    was rewritten after its rows were read must not be committed as processed, or the replacement
    would never be ingested."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"move_collision_rewritten_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    rewritten = b"7,8,9\n"
    collisions_before = move_collisions(node)
    rewrites_before = move_source_rewrites(node)

    put_s3_file_content(started_cluster, f"{files_path}/a/part.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b/part.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"/clickhouse/{table_name}",
            "processing_threads_num": 1,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
        hive_partitioning_path="*/",
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # Both files are read and inserted; `b/part.csv` is the one that collides with `a/part.csv`.
        put_s3_file_content(started_cluster, f"{files_path}/b/part.csv", rewritten)
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    wait_until(lambda: move_collisions(node) > collisions_before, timeout=90)
    wait_until(lambda: move_source_rewrites(node) > rewrites_before, timeout=90)
    # The collision did not commit the rewritten file, so its replacement is ingested later.
    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "1\t2\t3\n4\t5\t6\n7\t8\t9\n",
        timeout=90,
    )


def test_ordered_reads_a_rewritten_file_before_a_later_key(started_cluster):
    """An ordered queue whose post-processing finds a rewritten file must read the new generation
    before a later key moves the processed pointer past it."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"ordered_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={
            "processing_threads_num": 1,
            "max_processed_files_before_commit": 1,
        },
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # a.csv is read and inserted; its move has not looked at the source yet.
        put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"7,8,9\n")
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "1\t2\t3\n4\t5\t6\n7\t8\t9\n",
        timeout=90,
    )
    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (2, 0),
        timeout=90,
    )


def test_ordered_threads_keep_the_pointer_below_a_rewritten_file(started_cluster):
    """With two processing threads sharing one ordered bucket, a file read by the other thread in the
    same batch must not move the processed pointer past a file whose new generation is read again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"ordered_threads_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={
            "processing_threads_num": 2,
            "buckets": 1,
        },
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_LISTING_FAILPOINT)
        # Both keys are listed; the read of a.csv is pinned to the listed generation and now fails.
        put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"7,8,9\n")
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")

    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "4\t5\t6\n7\t8\t9\n",
        timeout=90,
    )
    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (2, 0),
        timeout=90,
    )


def test_ordered_parallel_inserts_keep_the_pointer_below_a_rewritten_file(started_cluster):
    """Concurrent inserts of an ordered queue without buckets must not let one of them move the processed
    pointer past a file whose new generation another one reads again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"ordered_parallel_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={
            "processing_threads_num": 2,
            "parallel_inserts": 1,
            "buckets": 1,
        },
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_LISTING_FAILPOINT)
        # Both keys are listed; the read of a.csv is pinned to the listed generation and now fails.
        put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"7,8,9\n")
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")

    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "4\t5\t6\n7\t8\t9\n",
        timeout=90,
    )
    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (2, 0),
        timeout=90,
    )


def test_ordered_rewrite_during_reader_construction_is_ingested(started_cluster):
    """The reader of a JSON file with parallel parsing already reads the object while it is constructed.
    A rewrite before that read must reset the claimed file, not move the pointer past it."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"ordered_construct_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/a.json", b'{"column1":1,"column2":2,"column3":3}\n')
    put_s3_file_content(started_cluster, f"{files_path}/b.json", b'{"column1":4,"column2":5,"column3":6}\n')

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        file_format="JSONEachRow",
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={
            "processing_threads_num": 1,
            "max_processed_files_before_commit": 1,
        },
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_LISTING_FAILPOINT)
        # Both keys are listed; the first read of a.json, made while its reader is constructed, now fails.
        put_s3_file_content(started_cluster, f"{files_path}/a.json", b'{"column1":7,"column2":8,"column3":9}\n')
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")

    wait_until(
        lambda: node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL")
        == "4\t5\t6\n7\t8\t9\n",
        timeout=90,
    )


def test_ordered_direct_select_keeps_the_pointer_below_a_rewritten_file(started_cluster):
    """A committing direct `SELECT` from an ordered queue with two processing threads sharing one bucket
    must not move the processed pointer past a file whose new generation is read again."""
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    table_name = f"ordered_select_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={
            "processing_threads_num": 2,
            "buckets": 1,
            "commit_on_select": 1,
        },
    )

    def select_rows():
        return [
            list(map(int, l.split()))
            for l in node.query(f"SELECT * FROM {table_name}").splitlines()
        ]

    rows = []
    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            first_select = executor.submit(select_rows)
            try:
                wait_failpoint_paused(node, PAUSE_AFTER_LISTING_FAILPOINT)
                # Both keys are listed; the read of a.csv is pinned to the listed generation and now fails.
                put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"7,8,9\n")
            finally:
                node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")
            rows += first_select.result()
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_LISTING_FAILPOINT}")

    # The failed read stops the ordered read, so b.csv may come with the new generation of a.csv.
    def read_both_files():
        rows.extend(select_rows())
        return [4, 5, 6] in rows and [7, 8, 9] in rows

    wait_until(read_both_files, timeout=90)
    assert sorted(rows) == [[4, 5, 6], [7, 8, 9]]
    assert move_counts(
        started_cluster, "S3Queue", None, files_path, processed_prefix
    ) == (2, 0)


# Paths under `move_multipart_` are copied with a multipart copy (configs/s3_multipart_copy.xml),
# which adds its idempotency id to the destination metadata.
@pytest.mark.parametrize(
    "table_prefix, description_size",
    [("move_big_metadata", 1900), ("move_multipart_metadata", 1840), ("move_multipart_metadata", 2020)],
)
def test_move_keeps_source_metadata_near_the_s3_limit(started_cluster, table_prefix, description_size):
    """A flattening move whose stamp would push the copy past the 2 KiB S3 user metadata limit still
    archives the object with its own metadata."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"{table_prefix}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    data = b"1,2,3\n"
    description = "a" * description_size
    started_cluster.minio_client.put_object(
        started_cluster.minio_bucket,
        f"{files_path}/part.csv",
        io.BytesIO(data),
        len(data),
        metadata={"description": description},
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (1, 0),
        timeout=60,
    )
    moved = started_cluster.minio_client.stat_object(
        started_cluster.minio_bucket, f"{processed_prefix}/part.csv"
    )
    assert moved.metadata["x-amz-meta-description"] == description
    assert read_s3_object(
        started_cluster, started_cluster.minio_bucket, f"{processed_prefix}/part.csv"
    ) == data


def test_after_processing_change_does_not_reach_a_batch_in_flight(started_cluster):
    """A batch keeps the `after_processing` action its files were read under, so an ALTER while
    the batch is in flight cannot make it act on a generation it did not pin. The next batch
    takes the new action."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"hot_action_{token}"
    files_path = f"{table_name}_data"
    put_s3_file_content(started_cluster, f"{files_path}/part_0.csv", b"1,2,3\n")
    put_s3_file_content(started_cluster, f"{files_path}/part_1.csv", b"4,5,6\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="delete",
        additional_settings={
            "processing_threads_num": 1,
            "max_processed_files_before_commit": 1,
        },
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        node.query(f"ALTER TABLE {table_name} MODIFY SETTING after_processing = 'keep'")
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # The first file was read for `delete`, so its batch still deletes it; the second batch keeps its file.
    wait_until(
        lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 2
    )
    wait_until(
        lambda: count_minio_objects(
            started_cluster, started_cluster.minio_bucket, files_path
        )
        == 1
    )
    time.sleep(2)
    assert (
        count_minio_objects(started_cluster, started_cluster.minio_bucket, files_path)
        == 1
    )
    assert (
        node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL")
        == "1\t2\t3\n4\t5\t6\n"
    )


def test_after_processing_change_keeps_the_move_destination_of_a_batch_in_flight(started_cluster):
    """A batch that read its file for `move` also keeps the destination settings it was started with, so an
    ALTER that switches to `keep` and clears the destination does not break its post-processing."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"hot_move_destination_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    put_s3_file_content(started_cluster, f"{files_path}/part.csv", b"1,2,3\n")

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        additional_settings={"processing_threads_num": 1},
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        node.query(
            f"ALTER TABLE {table_name} MODIFY SETTING after_processing = 'keep', after_processing_move_prefix = ''"
        )
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # The file was read for `move`, so its batch still moves it to the original prefix and ingests it once.
    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (1, 0),
        timeout=90,
    )
    assert (
        node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL")
        == "1\t2\t3\n"
    )


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_move_action_set_through_another_table_of_the_keeper_path(started_cluster, engine_name):
    """The action is shared by every table of a Keeper path, the move destination is not. A table whose own
    destination is not usable (incomplete, or an Azure one without credentials), which is valid for `keep`, must
    not read a file once another table switches the queue to `move`: it would insert the rows, fail to move the
    file before the commit and insert them again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    altered_table = f"shared_action_altered_{token}"
    table_name = f"shared_action_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    destination = f"{token}-destination"
    shared_settings = {
        "keeper_path": f"/clickhouse/{table_name}",
        "use_persistent_processing_nodes": 1,
        "processing_threads_num": 1,
    }
    if engine_name == "S3Queue":
        recreate_minio_bucket(started_cluster, destination)
        move_uri = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{destination}"
        # Only the URI of an external destination, without its keys.
        unusable_destination = {"after_processing_move_uri": move_uri}
        usable_destination = (
            f"after_processing_move_access_key_id = '{started_cluster.minio_access_key}', "
            f"after_processing_move_secret_access_key = '{started_cluster.minio_secret_key}'"
        )
    else:
        recreate_azurite_container(started_cluster, destination)
        # A bare endpoint: the destination is given in full, but it carries no credentials of its own.
        unusable_destination = {
            "after_processing_move_connection_string": started_cluster.env_variables[
                "AZURITE_STORAGE_ACCOUNT_URL"
            ],
            "after_processing_move_container": destination,
        }
        usable_destination = (
            "after_processing_move_connection_string = "
            f"'{started_cluster.env_variables['AZURITE_CONNECTION_STRING']}'"
        )

    create_table(
        started_cluster,
        node,
        altered_table,
        "unordered",
        files_path,
        additional_settings=shared_settings,
        engine_name=engine_name,
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={**shared_settings, **unusable_destination},
        engine_name=engine_name,
    )
    node.query(
        f"ALTER TABLE {altered_table} MODIFY SETTING after_processing = 'move', "
        f"after_processing_move_prefix = '{processed_prefix}'"
    )

    if engine_name == "S3Queue":
        put_s3_file_content(started_cluster, f"{files_path}/part.csv", b"1,2,3\n")
    else:
        put_azure_file_content(started_cluster, f"{files_path}/part.csv", b"1,2,3\n")
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: node.contains_in_log(
            f"the move destination of table default.{table_name} ("
        )
    )
    assert node.query(f"SELECT count() FROM {table_name}_dst") == "0\n"

    node.query(
        f"ALTER TABLE {table_name} MODIFY SETTING after_processing = 'move', {usable_destination}"
    )
    wait_until(
        lambda: move_counts(started_cluster, engine_name, destination, files_path, "")
        == (1, 0)
    )
    assert (
        node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL")
        == "1\t2\t3\n"
    )


@pytest.mark.parametrize(
    "destination_token",
    [None, "foreign-token"],
    ids=["no_move_token", "foreign_move_token"],
)
def test_move_forged_destination_provenance(started_cluster, destination_token):
    """The source generation proves nothing on its own: it is public, so only a move token this
    queue stamped may make a destination adoptable."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"move_versioned_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    sentinel = b"9,9,9\n"
    client = started_cluster.minio_client
    client.make_bucket(bucket)
    client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    put_s3_file_content(started_cluster, source_key, data, bucket=bucket)

    source = client.stat_object(bucket, source_key)
    assert source.version_id, "the source must carry a version id"
    # Everything a HeadObject of the source reveals, restamped on contents nobody copied there.
    metadata = {
        "clickhouse_move_source_path": source_key,
        "clickhouse_move_source_etag": f'"{source.etag}"',
        "clickhouse_move_source_last_modified": str(
            int(source.last_modified.timestamp())
        ),
        "clickhouse_move_source_version_id": source.version_id,
    }
    if destination_token:
        metadata["clickhouse_move_token"] = destination_token
    client.put_object(
        bucket,
        destination_key,
        io.BytesIO(sentinel),
        len(sentinel),
        metadata=metadata,
    )
    collisions_before = move_collisions(node)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1)
    wait_until(lambda: move_collisions(node) > collisions_before)
    # The destination is not this attempt's copy, so the source must survive untouched.
    assert count_minio_objects(started_cluster, bucket, files_path) == 1
    assert count_minio_objects(started_cluster, bucket, processed_prefix) == 1
    assert read_s3_object(started_cluster, bucket, destination_key) == sentinel


def test_move_token_is_scoped_to_the_keeper_name(started_cluster):
    """The same Keeper path under two Keeper names is two queues: neither may take the
    other's archive for its own committed copy and delete its source behind it."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    # The one string both queues are configured with; only the Keeper name qualifying it differs.
    shared_keeper_path = f"/clickhouse/test_move_aux_{token}"
    files_path = f"move_aux_{token}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    put_s3_file_content(started_cluster, source_key, data)

    # The queue on the auxiliary Keeper copies the object and then fails before the delete, so the
    # destination carries its stamp while the generation it stamped is still there to be read again.
    first = f"move_aux_first_{token}"
    create_table(
        started_cluster,
        node,
        first,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"{AUXILIARY_ZOOKEEPER_NAME}:{shared_keeper_path}",
            "after_processing_retries": 0,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_move_copy")
    try:
        create_mv(node, first, f"{first}_dst")
        wait_until(
            lambda: move_counts(
                started_cluster, "S3Queue", None, files_path, processed_prefix
            )
            == (1, 1)
        )
        # Both queues name the same path, so the first one's Keeper state has to be gone before the
        # second one exists, or the second would see the object as already processed and never read it.
        node.query(f"DROP TABLE {first}_mv SYNC")
        node.query(f"DROP TABLE {first} SYNC")
    finally:
        # Disabled only after the drop: the copy is visible before the failpoint is checked.
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_move_copy")
    assert move_counts(
        started_cluster, "S3Queue", None, files_path, processed_prefix
    ) == (1, 1)

    second = f"move_aux_second_{token}"
    create_table(
        started_cluster,
        node,
        second,
        "unordered",
        files_path,
        additional_settings={"keeper_path": shared_keeper_path},
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    collisions_before = move_collisions(node)
    create_mv(node, second, f"{second}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {second}_dst")) == 1)
    # The destination is the other queue's archive, not this one's committed copy.
    wait_until(lambda: move_collisions(node) > collisions_before)
    assert move_counts(
        started_cluster, "S3Queue", None, files_path, processed_prefix
    ) == (1, 1)
    assert (
        read_s3_object(started_cluster, started_cluster.minio_bucket, destination_key)
        == data
    )


def test_move_token_is_scoped_to_the_keeper_name_on_select(started_cluster):
    """A commit driven by a direct SELECT stamps and recognizes a move under the same queue
    identity as a background commit: one path under two Keeper names is two queues."""
    # A Keeper fault injected into a direct select fails the query itself instead of being retried.
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    # The one string both queues are configured with; only the Keeper name qualifying it differs.
    shared_keeper_path = f"/clickhouse/test_move_aux_select_{token}"
    files_path = f"move_aux_select_{token}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    put_s3_file_content(started_cluster, source_key, data)

    # The queue on the auxiliary Keeper copies the object and then fails before the delete, so the
    # destination carries its stamp while the generation it stamped is still there to be read again.
    first = f"move_aux_select_first_{token}"
    create_table(
        started_cluster,
        node,
        first,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": f"{AUXILIARY_ZOOKEEPER_NAME}:{shared_keeper_path}",
            "after_processing_retries": 0,
            "commit_on_select": 1,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_move_copy")
    try:
        assert [
            list(map(int, l.split()))
            for l in node.query(f"SELECT * FROM {first}").splitlines()
        ] == [[1, 2, 3]]
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_move_copy")
    assert move_counts(
        started_cluster, "S3Queue", None, files_path, processed_prefix
    ) == (1, 1)

    # Both queues name the same path, so the first one's Keeper state has to be gone before the
    # second one exists, or the second would see the object as already processed and never read it.
    node.query(f"DROP TABLE {first} SYNC")

    second = f"move_aux_select_second_{token}"
    create_table(
        started_cluster,
        node,
        second,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": shared_keeper_path,
            "commit_on_select": 1,
        },
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    collisions_before = move_collisions(node)

    # The select has to read the object for its commit to post-process it at all.
    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {second}").splitlines()
    ] == [[1, 2, 3]]
    # The destination is the other queue's archive, not this one's committed copy.
    wait_until(lambda: move_collisions(node) > collisions_before)
    assert move_counts(
        started_cluster, "S3Queue", None, files_path, processed_prefix
    ) == (1, 1)
    assert (
        read_s3_object(started_cluster, started_cluster.minio_bucket, destination_key)
        == data
    )


def test_move_does_not_remove_rewritten_source(started_cluster):
    """The delete that ends a move must not remove a generation the copy never consumed: it is
    pinned to the version that was copied, so a source replaced in between is left in place."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    # Only a version names one generation to a delete. On an unversioned bucket the delete can ask
    # for it with `If-Match` alone, which the MinIO these tests run against does not implement.
    bucket = f"versioned-{token}"
    table_name = f"move_rewritten_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    copied = b"1,2,3\n"
    rewritten = b"7,8,9\n"
    client = started_cluster.minio_client
    client.make_bucket(bucket)
    client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    put_s3_file_content(started_cluster, source_key, copied, bucket=bucket)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )
    moved_before = moved_objects(node)

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_COPY_FAILPOINT)
        # The copy is committed and the delete has not run yet: replace what it would delete.
        put_s3_file_content(started_cluster, source_key, rewritten, bucket=bucket)
        rewritten_version = client.stat_object(bucket, source_key).version_id
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")

    wait_until(lambda: moved_objects(node) > moved_before)
    assert read_s3_object(started_cluster, bucket, destination_key) == copied
    # The delete took the version the copy consumed, so the newer one is still the object.
    assert read_s3_object(started_cluster, bucket, source_key) == rewritten
    assert client.stat_object(bucket, source_key).version_id == rewritten_version


def test_move_copies_the_generation_its_provenance_names(started_cluster):
    """The move inspects the source, then the copy resolves the key again. A re-upload of the same
    bytes in between shares the `ETag` the copy is pinned to, so only the version keeps the copied
    bytes, the provenance and the deleted generation to the one the inspection saw."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"move_same_etag_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    ingested = client.put_object(
        Bucket=bucket, Key=source_key, Body=data, ContentType="text/csv"
    )["VersionId"]

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )
    collisions_before = move_collisions(node)

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT)
        # The provenance is built and the copy has not run yet. The same bytes under a new version
        # carry the same `ETag`, so the generation the copy picks is decided by the version alone.
        rewritten = client.put_object(
            Bucket=bucket, Key=source_key, Body=data, ContentType="text/plain"
        )["VersionId"]
        assert rewritten != ingested
        assert (
            client.head_object(Bucket=bucket, Key=source_key, VersionId=rewritten)[
                "ETag"
            ]
            == client.head_object(Bucket=bucket, Key=source_key, VersionId=ingested)[
                "ETag"
            ]
        )
    finally:
        node.query(
            f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}"
        )

    wait_until(
        lambda: count_minio_objects(started_cluster, bucket, processed_prefix) == 1
    )
    head = client.head_object(Bucket=bucket, Key=destination_key)
    # The copied generation is the one the provenance names, so the headers of the newer one are
    # nowhere on the destination.
    assert head["ContentType"] == "text/csv"
    assert head["Metadata"]["clickhouse_move_source_version_id"] == ingested
    assert read_s3_object(started_cluster, bucket, destination_key) == data
    # The delete removed the generation that was copied, and only it. The copy is published before
    # the source is deleted, so wait for the deletion.
    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    wait_until(lambda: source_versions() == {rewritten})
    assert move_collisions(node) == collisions_before


def test_move_takes_the_ingested_version_after_same_byte_reupload(started_cluster):
    """A re-upload of the same bytes after the read, before the move looks at the source, keeps the
    `ETag`. The move must still archive and delete the version that was read, not the newer one."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"move_reupload_before_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    ingested = client.put_object(
        Bucket=bucket, Key=source_key, Body=data, ContentType="text/csv"
    )["VersionId"]

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The rows are read and inserted; the move has not looked at the source yet.
        reuploaded = client.put_object(
            Bucket=bucket, Key=source_key, Body=data, ContentType="text/plain"
        )["VersionId"]
        assert reuploaded != ingested
        assert (
            client.head_object(Bucket=bucket, Key=source_key, VersionId=reuploaded)[
                "ETag"
            ]
            == client.head_object(Bucket=bucket, Key=source_key, VersionId=ingested)[
                "ETag"
            ]
        )
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # The move ends with the delete of one version, whichever it took.
    wait_until(lambda: len(source_versions()) == 1)
    assert source_versions() == {reuploaded}
    head = client.head_object(Bucket=bucket, Key=destination_key)
    assert head["ContentType"] == "text/csv"
    assert head["Metadata"]["clickhouse_move_source_version_id"] == ingested


def test_move_takes_the_ingested_version_after_source_deleted(started_cluster):
    """A source deleted after the read has no current version, so the move looks up the version that
    was read. A re-upload of the same bytes right after that lookup must not be moved in its place."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"move_deleted_before_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    data = b"1,2,3\n"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    ingested = client.put_object(
        Bucket=bucket, Key=source_key, Body=data, ContentType="text/csv"
    )["VersionId"]

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        bucket=bucket,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The rows are read and inserted; a delete marker now hides the version that was read.
        client.delete_object(Bucket=bucket, Key=source_key)
        node.query(
            f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}"
        )
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT)
        # The move has found the version that was read; the same bytes come back before the copy.
        reuploaded = client.put_object(
            Bucket=bucket, Key=source_key, Body=data, ContentType="text/plain"
        )["VersionId"]
        assert reuploaded != ingested
    finally:
        node.query(
            f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}"
        )

    wait_until(lambda: source_versions() == {reuploaded})
    head = client.head_object(Bucket=bucket, Key=destination_key)
    assert head["ContentType"] == "text/csv"
    assert head["Metadata"]["clickhouse_move_source_version_id"] == ingested
    # The newer version is still the object, not hidden behind a delete marker.
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded


def test_delete_takes_the_version_a_random_access_read_saw(started_cluster):
    """A Parquet file bigger than the prefetch is read only by ranged reads. The delete must still
    remove the version that was read, so a same-byte re-upload after the read stays the object."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"delete_random_read_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.parquet"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    node.query(
        f"INSERT INTO FUNCTION s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{source_key}', "
        f"'{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', 'Parquet') "
        "SELECT number AS column1, number * 2 AS column2, number * 3 AS column3 FROM numbers(200000) "
        "SETTINGS output_format_parquet_compression_method = 'none'"
    )
    ingested = client.head_object(Bucket=bucket, Key=source_key)["VersionId"]
    data = client.get_object(Bucket=bucket, Key=source_key, VersionId=ingested)[
        "Body"
    ].read()
    assert len(data) > 2 * 1024 * 1024

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        file_format="Parquet",
        after_processing="delete",
        bucket=bucket,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The rows are read and inserted; the same bytes are uploaded again before the delete.
        reuploaded = client.put_object(Bucket=bucket, Key=source_key, Body=data)[
            "VersionId"
        ]
        assert reuploaded != ingested
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # Only the version that was read is deleted; no delete marker hides the newer one.
    wait_until(lambda: source_versions() == {reuploaded})
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded
    assert int(node.query(f"SELECT count() FROM {table_name}_dst")) == 200000


def test_tags_of_the_version_the_one_format_consumed(started_cluster):
    """`_tags` of an ordinary queue (no `versionId` in the URL) are the tags of the version that was consumed,
    even when a new version is uploaded between the claim of the consumed version and the tag lookup."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"tags_one_format_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    ingested = client.put_object(
        Bucket=bucket, Key=source_key, Body=b"1,2,3\n", Tagging="generation=old"
    )["VersionId"]

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="column1 UInt8",
        file_format="One",
        after_processing="delete",
        bucket=bucket,
    )
    node.query(
        f"CREATE TABLE {table_name}_dst (generation String) ENGINE = MergeTree ORDER BY tuple()"
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")
    try:
        node.query(
            f"CREATE MATERIALIZED VIEW {table_name}_mv TO {table_name}_dst "
            f"AS SELECT _tags['generation'] AS generation FROM {table_name}"
        )
        wait_failpoint_paused(node, PAUSE_BEFORE_TAGS_FETCH_FAILPOINT)
        # The version is claimed; a new one is uploaded before the tags are fetched.
        replaced = client.put_object(
            Bucket=bucket, Key=source_key, Body=b"4,5,6,7\n", Tagging="generation=new"
        )["VersionId"]
        assert replaced != ingested
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")

    # The consumed version is deleted, and its own tags are emitted.
    wait_until(
        lambda: {
            version["VersionId"]
            for version in client.list_object_versions(Bucket=bucket, Prefix=source_key).get(
                "Versions", []
            )
        }
        == {replaced}
    )
    assert node.query(f"SELECT generation FROM {table_name}_dst") == "old\n"


def test_tags_of_the_generation_the_one_format_consumed_unversioned(started_cluster):
    """On an unversioned bucket the tags of a claimed generation cannot be requested after a rewrite. A row of `One` must
    not combine the claimed generation with the tags of the rewritten object: the file is reset and read again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = started_cluster.minio_bucket
    table_name = f"tags_one_format_unversioned_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    client.put_object(
        Bucket=bucket, Key=source_key, Body=b"1,2,3\n", Tagging="generation=old"
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="column1 UInt8",
        file_format="One",
        after_processing="delete",
        bucket=bucket,
        # The reset file is read again by the next poll.
        additional_settings={
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
        },
    )
    node.query(
        f"CREATE TABLE {table_name}_dst (size UInt64, generation String) ENGINE = MergeTree ORDER BY tuple()"
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")
    try:
        node.query(
            f"CREATE MATERIALIZED VIEW {table_name}_mv TO {table_name}_dst "
            f"AS SELECT _size AS size, _tags['generation'] AS generation FROM {table_name}"
        )
        wait_failpoint_paused(node, PAUSE_BEFORE_TAGS_FETCH_FAILPOINT)
        # The generation is claimed; the object is rewritten before the tags are fetched.
        client.put_object(
            Bucket=bucket, Key=source_key, Body=b"4,5,6,7\n", Tagging="generation=new"
        )
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")

    def source_exists():
        return "Contents" in client.list_objects_v2(Bucket=bucket, Prefix=source_key)

    # Only the rewritten object is ingested, with its own size and tags, and then deleted.
    wait_until(lambda: not source_exists())
    assert node.query(f"SELECT size, generation FROM {table_name}_dst") == "8\tnew\n"


def test_tags_of_the_generation_rewritten_between_head_and_tagging_unversioned(
    started_cluster,
):
    """`GetObjectTagging` returns the tags of the current object and names no `ETag`. On an unversioned bucket a rewrite
    between the `HeadObject` of the tag lookup and `GetObjectTagging` must not label the tags of the rewritten object with
    the generation that `HeadObject` described: the file is reset and read again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = started_cluster.minio_bucket
    table_name = f"tags_head_tagging_unversioned_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    client.put_object(
        Bucket=bucket, Key=source_key, Body=b"1,2,3\n", Tagging="generation=old"
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="column1 UInt8",
        file_format="One",
        after_processing="delete",
        bucket=bucket,
        # The reset file is read again by the next poll.
        additional_settings={
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
        },
    )
    node.query(
        f"CREATE TABLE {table_name}_dst (size UInt64, generation String) ENGINE = MergeTree ORDER BY tuple()"
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BETWEEN_HEAD_AND_TAGGING_FAILPOINT}")
    try:
        node.query(
            f"CREATE MATERIALIZED VIEW {table_name}_mv TO {table_name}_dst "
            f"AS SELECT _size AS size, _tags['generation'] AS generation FROM {table_name}"
        )
        wait_failpoint_paused(node, PAUSE_BETWEEN_HEAD_AND_TAGGING_FAILPOINT)
        # `HeadObject` has described the claimed generation; the object is rewritten before `GetObjectTagging`.
        client.put_object(
            Bucket=bucket, Key=source_key, Body=b"4,5,6,7\n", Tagging="generation=new"
        )
    finally:
        node.query(
            f"SYSTEM DISABLE FAILPOINT {PAUSE_BETWEEN_HEAD_AND_TAGGING_FAILPOINT}"
        )

    def source_exists():
        return "Contents" in client.list_objects_v2(Bucket=bucket, Prefix=source_key)

    # Only the rewritten object is ingested, with its own size and tags, and then deleted.
    wait_until(lambda: not source_exists())
    assert node.query(f"SELECT size, generation FROM {table_name}_dst") == "8\tnew\n"


def test_tags_of_the_version_a_byte_reading_format_consumed(started_cluster):
    """A format that reads bytes learns its version only from the response, after the tags are fetched. Rows must never
    be returned with the tags of another version than the one whose bytes they were read from."""
    # The object is consumed by a query, which does not retry a commit failed by the keeper fault injection.
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"tags_csv_format_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    data = b"1,2,3\n"
    ingested = client.put_object(
        Bucket=bucket, Key=source_key, Body=data, Tagging="generation=old"
    )["VersionId"]

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="a UInt8, b UInt8, c UInt8",
        file_format="CSV",
        after_processing="delete",
        bucket=bucket,
        additional_settings={"commit_on_select": 1},
    )
    node.query(
        f"CREATE TABLE {table_name}_dst (generation String) ENGINE = MergeTree ORDER BY tuple()"
    )
    # The object is consumed by a query, so that it can read without the prefetch. The prefetch is submitted when the
    # read buffer is created, before the tags are fetched, and it could read the temporary new version while it exists:
    # its bytes and its tags do belong together, so its rows would be accepted. Without it, the first byte is requested
    # only after both failpoints.
    consume = (
        f"INSERT INTO {table_name}_dst SELECT _tags['generation'] FROM {table_name} "
        "SETTINGS remote_filesystem_read_prefetch = 0"
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")
    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_TAGS_FETCH_FAILPOINT}")
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        first_read = pool.submit(node.query, consume)
        wait_failpoint_paused(node, PAUSE_BEFORE_TAGS_FETCH_FAILPOINT)
        # The same bytes are uploaded again with other tags, so the tags are fetched from the new version.
        replaced = client.put_object(
            Bucket=bucket, Key=source_key, Body=data, Tagging="generation=new"
        )["VersionId"]
        assert replaced != ingested
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")
        wait_failpoint_paused(node, PAUSE_AFTER_TAGS_FETCH_FAILPOINT)
        # The new version is removed before the read, so the bytes of the old version are read.
        client.delete_object(Bucket=bucket, Key=source_key, VersionId=replaced)
        assert source_versions() == {ingested}
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_TAGS_FETCH_FAILPOINT}")
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_TAGS_FETCH_FAILPOINT}")
    first_read.result(timeout=60)
    pool.shutdown()

    # The rows read from the old version were not returned with the tags of the new one, and the file was reset.
    assert node.query(f"SELECT count() FROM {table_name}_dst") == "0\n"
    assert source_versions() == {ingested}

    # The file is read again with its own tags, and the version that was read is deleted.
    def consumed():
        node.query(consume)
        return source_versions() == set()

    wait_until(consumed, timeout=60)
    assert node.query(f"SELECT generation FROM {table_name}_dst") == "old\n"


def test_delete_takes_the_version_the_one_format_consumed(started_cluster):
    """The `One` format does not read the object. The delete must still remove only the version
    that was consumed, so a same-byte re-upload after the consumption stays the object."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"delete_one_format_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    data = b"1,2,3\n"
    ingested = client.put_object(Bucket=bucket, Key=source_key, Body=data)["VersionId"]

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="column1 UInt8",
        file_format="One",
        after_processing="delete",
        bucket=bucket,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst", format="column1 UInt8")
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The row is inserted; the same bytes are uploaded again before the delete.
        reuploaded = client.put_object(Bucket=bucket, Key=source_key, Body=data)[
            "VersionId"
        ]
        assert reuploaded != ingested
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")

    # Only the consumed version is deleted; no delete marker hides the newer one.
    wait_until(lambda: source_versions() == {reuploaded})
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded
    assert int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1


@pytest.mark.parametrize("after_processing", ["delete", "move"])
def test_post_processing_takes_the_version_of_an_empty_object(started_cluster, after_processing):
    """A prefetched read of a zero-byte object sends no `GET`, so it never learns the S3 version. Post-processing must
    still take only the version that was consumed, so an empty re-upload after the consumption stays the object."""
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"empty_object_{after_processing}_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    ingested = client.put_object(Bucket=bucket, Key=source_key, Body=b"")["VersionId"]

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing=after_processing,
        move_to_prefix=processed_prefix if after_processing == "move" else None,
        bucket=bucket,
        additional_settings={"commit_on_select": 1},
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        select = pool.submit(
            node.query,
            f"SELECT * FROM {table_name} SETTINGS s3_skip_empty_files = 0",
        )
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The empty object is consumed; an empty object is uploaded again before the post-processing.
        reuploaded = client.put_object(Bucket=bucket, Key=source_key, Body=b"")["VersionId"]
        assert reuploaded != ingested
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    assert select.result(timeout=60) == ""
    pool.shutdown()

    # Only the consumed version is taken; the re-upload is neither hidden by a delete marker nor moved.
    wait_until(lambda: source_versions() == {reuploaded})
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded
    if after_processing == "move":
        head = client.head_object(Bucket=bucket, Key=f"{processed_prefix}/part.csv")
        assert head["Metadata"]["clickhouse_move_source_version_id"] == ingested


@pytest.mark.parametrize(
    "read_settings",
    [
        "filesystem_cache_name = 's3queue_cache', enable_filesystem_cache = 1",
        "use_reader_executor = 1, remote_filesystem_read_prefetch = 0",
    ],
    ids=["filesystem_cache", "reader_executor"],
)
def test_delete_takes_the_version_a_cached_read_saw(started_cluster, read_settings):
    """A read through the filesystem cache or the reader executor does not report the S3 version. The delete
    must still remove only the version that was read, so a same-byte re-upload after the read stays the object."""
    # A Keeper fault injected into a direct select fails the query itself instead of being retried.
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"delete_cached_read_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    client.put_object(Bucket=bucket, Key=source_key, Body=data)

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="delete",
        bucket=bucket,
        additional_settings={"commit_on_select": 1},
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        select = pool.submit(
            node.query,
            f"SELECT * FROM {table_name} SETTINGS {read_settings}",
        )
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The rows are read through the cache; the same bytes are uploaded again before the delete.
        reuploaded = client.put_object(Bucket=bucket, Key=source_key, Body=data)[
            "VersionId"
        ]
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    assert select.result(timeout=60) == "1\t2\t3\n"
    pool.shutdown()

    # Only the version that was read is deleted; no delete marker hides the newer one.
    wait_until(lambda: source_versions() == {reuploaded})
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded


def test_delete_takes_the_version_a_parquet_cache_read_saw(started_cluster):
    """The Parquet metadata and columns caches can serve a whole file without a GET, so such a read cannot learn the S3
    version. A queue read pinned to its generation skips those caches, so the delete removes only the version read."""
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"delete_parquet_cache_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.parquet"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    url = f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}/{bucket}/{source_key}"
    structure = "column1 UInt32, column2 UInt32, column3 UInt32"
    credentials = f"'{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}'"
    node.query(f"INSERT INTO FUNCTION s3('{url}', {credentials}, 'Parquet', '{structure}') SELECT 1, 2, 3")
    data = client.get_object(Bucket=bucket, Key=source_key)["Body"].read()
    cache_settings = "use_parquet_metadata_cache = 1, use_columns_cache = 1, remote_filesystem_read_prefetch = 0"

    def source_versions():
        return {
            version["VersionId"]
            for version in client.list_object_versions(
                Bucket=bucket, Prefix=source_key
            ).get("Versions", [])
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="delete",
        bucket=bucket,
        file_format="Parquet",
        additional_settings={"commit_on_select": 0},
    )
    # A read that does not commit warms both caches for the read that does.
    assert node.query(f"SELECT * FROM {table_name} SETTINGS {cache_settings}") == "1\t2\t3\n"
    node.query(f"ALTER TABLE {table_name} MODIFY SETTING commit_on_select = 1")

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        select = pool.submit(
            node.query,
            f"SELECT * FROM {table_name} SETTINGS {cache_settings}",
        )
        wait_failpoint_paused(node, PAUSE_BEFORE_POST_PROCESS_FAILPOINT)
        # The same bytes are uploaded again before the delete.
        reuploaded = client.put_object(Bucket=bucket, Key=source_key, Body=data)[
            "VersionId"
        ]
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_BEFORE_POST_PROCESS_FAILPOINT}")
    assert select.result(timeout=60) == "1\t2\t3\n"
    pool.shutdown()

    # Only the version that was read is deleted; no delete marker hides the newer one.
    wait_until(lambda: source_versions() == {reuploaded})
    assert client.head_object(Bucket=bucket, Key=source_key)["VersionId"] == reuploaded


def test_move_tokens_of_different_queues_do_not_alias(started_cluster):
    """The move token hashes the queue identity and the source path. Queue `.../a` reading `bc/part.csv` and queue
    `.../ab` reading `c/part.csv` concatenate to the same string, so the second queue must still see a collision."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"alias-{token}"
    keeper_prefix = f"/clickhouse/test_alias_{token}/"
    started_cluster.minio_client.make_bucket(bucket)
    data = b"1,2,3\n"
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    # The token also hashes the ETag and the second-precision Last-Modified, so both must match.
    for _ in range(10):
        client.put_object(Bucket=bucket, Key="bc/part.csv", Body=data)
        client.put_object(Bucket=bucket, Key="c/part.csv", Body=data)
        if client.head_object(Bucket=bucket, Key="bc/part.csv")["LastModified"] == client.head_object(Bucket=bucket, Key="c/part.csv")["LastModified"]:
            break
    else:
        pytest.skip("could not upload both objects within one second")

    def collisions():
        return int(node.query("SELECT sum(value) FROM system.events WHERE event = 'ObjectStorageQueueMoveCollisions'") or 0)

    for queue, files_path in (("a", "bc"), ("ab", "c")):
        create_table(
            started_cluster,
            node,
            f"alias_{queue}_{token}",
            "unordered",
            files_path,
            after_processing="move",
            move_to_prefix="done",
            bucket=bucket,
            additional_settings={"keeper_path": keeper_prefix + queue},
        )
        collisions_before = collisions()
        create_mv(node, f"alias_{queue}_{token}", f"alias_{queue}_{token}_dst")
        wait_until(lambda: node.query(f"SELECT count() FROM alias_{queue}_{token}_dst") == "1\n", timeout=60)
        if queue == "a":
            wait_until(lambda: count_minio_objects(started_cluster, bucket, "bc/") == 0, timeout=60)

    # The first queue archived its file; the second one reports the collision and keeps its source.
    wait_until(lambda: collisions() > collisions_before, timeout=60)
    assert count_minio_objects(started_cluster, bucket, "c/") == 1
    assert count_minio_objects(started_cluster, bucket, "done/") == 1


def test_null_version_in_the_url_reads_the_listed_generation(started_cluster):
    """`versionId=null` names whatever was last uploaded while versioning was off, so it pins no generation.
    The queue reads and deletes the generation it listed, not the older `null` version."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"null_version_url_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    # The upload made before versioning is the `null` version; the listed one is newer.
    client.put_object(Bucket=bucket, Key=source_key, Body=b"1,2,3\n")
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client.put_object(Bucket=bucket, Key=source_key, Body=b"4,5,6\n")

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/*?versionId=null"
    node.query(
        f"""
        CREATE TABLE {table_name} (column1 UInt32, column2 UInt32, column3 UInt32)
        ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', CSV)
        SETTINGS mode = 'unordered', after_processing = 'delete', keeper_path = '/clickhouse/test_{table_name}'
        """
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1)
    assert node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst") == "4\t5\t6\n"
    # Only the listed version is deleted; the `null` one stays as it was.
    wait_until(
        lambda: {
            version["VersionId"]
            for version in client.list_object_versions(Bucket=bucket, Prefix=source_key).get("Versions", [])
        }
        == {"null"}
    )
    assert client.get_object(Bucket=bucket, Key=source_key, VersionId="null")["Body"].read() == b"1,2,3\n"


@pytest.mark.parametrize("destination", ["other_bucket", "same_bucket"])
def test_explicit_version_in_the_url_moves_the_selected_version(started_cluster, destination):
    """An explicit `versionId` selects an older version than the one the listing describes. The `ETag` that
    post-processing checks must be the one of the version that was read, not the listed one, otherwise every
    move is refused after the rows were inserted, and the file is ingested again and again."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    destination_bucket = f"sink-{token}"
    table_name = f"explicit_version_url_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    recreate_minio_bucket(started_cluster, destination_bucket)
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    # Equal lengths, so that only the `ETag` tells the selected version from the listed one.
    selected_version = client.put_object(Bucket=bucket, Key=source_key, Body=b"1,2,3\n")["VersionId"]
    latest_version = client.put_object(Bucket=bucket, Key=source_key, Body=b"4,5,6\n")["VersionId"]

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/*?versionId={selected_version}"
    move_uri = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{destination_bucket}"
    move_settings = ""
    if destination == "other_bucket":
        move_settings = f"""
            after_processing_move_uri = '{move_uri}',
            after_processing_move_access_key_id = '{started_cluster.minio_access_key}',
            after_processing_move_secret_access_key = '{started_cluster.minio_secret_key}',"""
    else:
        destination_bucket = bucket
    node.query(
        f"""
        CREATE TABLE {table_name} (column1 UInt32, column2 UInt32, column3 UInt32)
        ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', CSV)
        SETTINGS mode = 'unordered', after_processing = 'move', keeper_path = '/clickhouse/test_{table_name}',
            s3queue_loading_retries = 0,{move_settings}
            after_processing_move_prefix = '{processed_prefix}',
            after_processing_move_preserve_path = 1
        """
    )
    moved_before = moved_objects(node)
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: moved_objects(node) > moved_before)
    wait_until(lambda: count_minio_objects(started_cluster, destination_bucket, processed_prefix) == 1)
    # The selected version was archived and removed; the latest one stays the object.
    wait_until(
        lambda: {
            version["VersionId"]
            for version in client.list_object_versions(Bucket=bucket, Prefix=source_key).get("Versions", [])
        }
        == {latest_version}
    )
    assert read_s3_object(started_cluster, bucket, source_key) == b"4,5,6\n"
    # Ingested once: the move succeeded, so the file was committed and is not read again.
    assert node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst") == "1\t2\t3\n"


def test_explicit_version_longer_than_the_latest_is_read_whole(started_cluster):
    """The read of a version selected by the URL is bounded by that version's size, not the listed latest one's,
    otherwise only a prefix is ingested and `delete` then removes the selected version with its unread rows."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"explicit_version_size_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    selected_version = client.put_object(Bucket=bucket, Key=source_key, Body=b"1,2,3\n7,8,9\n")["VersionId"]
    latest_version = client.put_object(Bucket=bucket, Key=source_key, Body=b"4,5,6\n")["VersionId"]

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/*?versionId={selected_version}"
    node.query(
        f"""
        CREATE TABLE {table_name} (column1 UInt32, column2 UInt32, column3 UInt32)
        ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', CSV)
        SETTINGS mode = 'unordered', after_processing = 'delete', keeper_path = '/clickhouse/test_{table_name}',
            s3queue_loading_retries = 0
        """
    )
    create_mv(node, table_name, f"{table_name}_dst")

    # The selected version was deleted; the latest one stays the object.
    wait_until(
        lambda: {
            version["VersionId"]
            for version in client.list_object_versions(Bucket=bucket, Prefix=source_key).get("Versions", [])
        }
        == {latest_version}
    )
    assert (
        node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY column1")
        == "1\t2\t3\n7\t8\t9\n"
    )


def test_explicit_version_in_the_url_reads_its_own_tags(started_cluster):
    """`_tags` of a version selected by the URL are the tags of that version, not of the latest one,
    including when the selected version has no tags at all."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"explicit_version_tags_{token}"
    files_path = f"{table_name}_data"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )

    def check(key, selected_tagging, expected_generation):
        source_key = f"{files_path}/{key}/part.csv"
        put_args = {"Bucket": bucket, "Key": source_key, "Body": b"1,2,3\n"}
        if selected_tagging:
            put_args["Tagging"] = selected_tagging
        selected_version = client.put_object(**put_args)["VersionId"]
        client.put_object(Bucket=bucket, Key=source_key, Body=b"4,5,6\n", Tagging="generation=new")

        url = (
            f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/{key}/*"
            f"?versionId={selected_version}"
        )
        queue = f"{table_name}_{key}"
        node.query(
            f"""
            CREATE TABLE {queue} (column1 UInt32, column2 UInt32, column3 UInt32)
            ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', CSV)
            SETTINGS mode = 'unordered', keeper_path = '/clickhouse/test_{queue}', s3queue_loading_retries = 0
            """
        )
        result = node.query(
            f"SELECT column1, _tags['generation'] FROM {queue} SETTINGS stream_like_engine_allow_direct_select = 1"
        )
        assert result == f"1\t{expected_generation}\n", result

    check("tagged", "generation=old", "old")
    check("untagged", None, "")


def test_failed_lookup_of_the_selected_version_releases_the_file(started_cluster):
    """The lookup of a version selected by the URL runs after the file is claimed. When it fails, the claim is
    released without spending a retry, so the file is consumed later even with `s3queue_loading_retries = 0`."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"selected_version_lookup_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    selected_version = client.put_object(Bucket=bucket, Key=source_key, Body=b"1,2,3\n")["VersionId"]
    client.put_object(Bucket=bucket, Key=source_key, Body=b"4,5,6\n")

    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/*?versionId={selected_version}"
    node.query(
        f"""
        CREATE TABLE {table_name} (column1 UInt32, column2 UInt32, column3 UInt32)
        ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', CSV)
        SETTINGS mode = 'exclusive', after_processing = 'keep', keeper_path = '/clickhouse/test_{table_name}',
            s3queue_loading_retries = 0
        """
    )
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_selected_version_lookup")
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1, timeout=60)
    assert node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst") == "1\t2\t3\n"
    assert node.contains_in_log(f"Failed to get the metadata of the version {selected_version}")


def test_failed_lookup_of_the_selected_version_releases_the_file_of_an_ordered_queue(started_cluster):
    """A file of an ordered queue whose lookup of the version selected by the URL failed is released, and it is read
    by a later poll."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"selected_version_ordered_{token}"
    files_path = f"{table_name}_data"
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    selected_version = client.put_object(Bucket=bucket, Key=f"{files_path}/a.csv", Body=b"1,2,3\n")["VersionId"]

    # A version belongs to one key, and the metadata of every key is requested for the selected version, so no other
    # key can be consumed through this URL: the selected version is the only object of the queue.
    url = f"http://{started_cluster.minio_host}:{started_cluster.minio_port}/{bucket}/{files_path}/*?versionId={selected_version}"
    node.query(
        f"""
        CREATE TABLE {table_name} (column1 UInt8)
        ENGINE = S3Queue('{url}', '{started_cluster.minio_access_key}', '{started_cluster.minio_secret_key}', One)
        SETTINGS mode = 'ordered', after_processing = 'keep', keeper_path = '/clickhouse/test_{table_name}',
            s3queue_loading_retries = 0, s3queue_processing_threads_num = 1
        """
    )
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_selected_version_lookup")
    create_mv(node, table_name, f"{table_name}_dst", format="column1 UInt8")

    wait_until(
        lambda: int(node.query(f"SELECT count() FROM {table_name}_dst WHERE _path LIKE '%/a.csv'")) == 1,
        timeout=60,
    )
    assert node.contains_in_log(f"Failed to get the metadata of the version {selected_version}")


@pytest.mark.parametrize("after_processing", ["move", "delete"])
def test_same_byte_reupload_between_listing_and_read(started_cluster, after_processing):
    """The listing has no versions, so the read is pinned by `ETag` only. A same-byte re-upload
    between the listing and the read is the version read and post-processed; the listed one stays."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"reupload_before_read_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    contents = {f"{files_path}/a.csv": b"1,2,3\n", f"{files_path}/b.csv": b"4,5,6\n"}
    minio = started_cluster.minio_client
    minio.make_bucket(bucket)
    minio.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    listed = {
        key: client.put_object(
            Bucket=bucket, Key=key, Body=data, ContentType="text/csv"
        )["VersionId"]
        for key, data in contents.items()
    }

    def versions(key):
        return {
            version["VersionId"]
            for version in client.list_object_versions(Bucket=bucket, Prefix=key).get(
                "Versions", []
            )
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        # One file per commit, so the second file waits listed but unread behind the first commit.
        additional_settings={
            "processing_threads_num": 1,
            "max_processed_files_before_commit": 1,
        },
        after_processing=after_processing,
        move_to_prefix=processed_prefix if after_processing == "move" else None,
        bucket=bucket,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_COMMIT_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_COMMIT_FAILPOINT)
        # One file is committed and its version is gone; the other one is listed but not read yet.
        pending = [key for key in contents if versions(key) == {listed[key]}]
        assert len(pending) == 1
        key = pending[0]
        reuploaded = client.put_object(
            Bucket=bucket, Key=key, Body=contents[key], ContentType="text/plain"
        )["VersionId"]
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_COMMIT_FAILPOINT}")

    # The post-processing took the re-uploaded version, so the listed one is the object again.
    wait_until(lambda: versions(key) == {listed[key]})
    assert read_s3_object(started_cluster, bucket, key) == contents[key]
    assert sorted(
        node.query(f"SELECT column1, column2, column3 FROM {table_name}_dst").splitlines()
    ) == ["1\t2\t3", "4\t5\t6"]
    if after_processing == "move":
        head = client.head_object(
            Bucket=bucket, Key=f"{processed_prefix}/{key.rsplit('/', 1)[1]}"
        )
        assert head["ContentType"] == "text/plain"
        assert head["Metadata"]["clickhouse_move_source_version_id"] == reuploaded


def test_unguarded_external_move_deletes_only_the_copied_version(started_cluster):
    """A move to another bucket that preserves the path needs no destination guard, but its delete
    must still take only the version the copy consumed: a re-upload of the same bytes carries the
    same `ETag`, so nothing but the version tells the two generations apart."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    destination_bucket = f"sink-{token}"
    table_name = f"move_unguarded_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    client = started_cluster.minio_client
    client.make_bucket(bucket)
    client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    recreate_minio_bucket(started_cluster, destination_bucket)
    put_s3_file_content(started_cluster, source_key, data, bucket=bucket)
    ingested_version = client.stat_object(bucket, source_key).version_id

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination_bucket,
        preserve_move_path=True,
        bucket=bucket,
    )
    moved_before = moved_objects(node)

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_COPY_FAILPOINT)
        # The copy is committed and the delete has not run yet. The same bytes under a new version
        # carry the `ETag` the ingested generation had, so only the version refuses this one.
        put_s3_file_content(started_cluster, source_key, data, bucket=bucket)
        rewritten_version = client.stat_object(bucket, source_key).version_id
        assert rewritten_version != ingested_version
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")

    wait_until(lambda: moved_objects(node) > moved_before)
    assert (
        count_minio_objects(started_cluster, destination_bucket, processed_prefix) == 1
    )
    # The generation that was ingested is gone; the newer one is still the object, not a version
    # hidden behind a delete marker.
    assert client.stat_object(bucket, source_key).version_id == rewritten_version
    assert read_s3_object(started_cluster, bucket, source_key) == data


def test_external_move_writes_with_the_move_credentials(started_cluster):
    """A move to another bucket of the same endpoint must write with the move keys. With wrong
    move keys nothing is copied and the source stays, even though the source keys could write there."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    destination_bucket = f"sink-{token}"
    table_name = f"move_credentials_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    recreate_minio_bucket(started_cluster, destination_bucket)
    put_s3_file_content(started_cluster, source_key, data)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=destination_bucket,
        preserve_move_path=True,
        additional_settings={
            "after_processing_move_access_key_id": "wrong_key",
            "after_processing_move_secret_access_key": "wrong_secret",
        },
    )
    moved_before = moved_objects(node)
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(lambda: node.contains_in_log(f"Failed to move S3 object {source_key}"))
    assert count_minio_objects(started_cluster, destination_bucket, "") == 0
    assert read_s3_object(started_cluster, started_cluster.minio_bucket, source_key) == data
    assert moved_objects(node) == moved_before


@pytest.mark.parametrize("move_endpoint", ["host_name", "ip_address"])
def test_external_move_onto_the_source_itself_is_refused(started_cluster, move_endpoint):
    """A prefixless move to the source bucket with other keys maps every object onto itself. Copying it onto itself
    (the buffered copy keeps the `ETag` of the same bytes) and then removing the source would lose it, so it stays.
    The source bucket must be recognized also when the move names its service by another endpoint (its IP address)."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = started_cluster.minio_bucket
    table_name = f"move_onto_itself_{move_endpoint}_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    put_s3_file_content(started_cluster, source_key, data)
    client = started_cluster.minio_client
    last_modified = client.stat_object(bucket, source_key).last_modified

    # Other keys for the move, so that it cannot use the native copy and re-uploads the bytes it reads.
    move_access_key = f"mover{token}"
    move_secret_key = f"mover-secret-{token}"
    admin = MinioAdmin(
        endpoint=f"{started_cluster.minio_ip}:{started_cluster.minio_port}",
        credentials=StaticProvider(
            started_cluster.minio_access_key, started_cluster.minio_secret_key
        ),
        secure=False,
    )
    admin.user_add(move_access_key, move_secret_key)
    admin.attach_policy(["readwrite"], user=move_access_key)

    additional_settings = {
        "after_processing_move_access_key_id": move_access_key,
        "after_processing_move_secret_access_key": move_secret_key,
    }
    if move_endpoint == "ip_address":
        # The source is read through `minio1`; the move addresses the same MinIO by its IP address.
        additional_settings["after_processing_move_uri"] = (
            f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}/{bucket}"
        )

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_bucket=bucket,
        additional_settings=additional_settings,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: node.contains_in_log(
            f"Not moving object {source_key}: the move destination is the object itself"
        )
    )
    assert int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1
    # Nothing was written over the source.
    assert client.stat_object(bucket, source_key).last_modified == last_modified
    assert read_s3_object(started_cluster, bucket, source_key) == data


def test_external_move_to_an_access_point_with_the_source_key_is_refused(started_cluster):
    """An access point alias (`...-s3alias`) names the objects of a bucket whose name it does not contain, so a
    prefixless move to it may be a move of every object onto itself. It is refused, as is a move onto the object itself.
    MinIO has no access points; a bucket with such a name stands in for one."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = started_cluster.minio_bucket
    alias_bucket = f"ap-{token}-s3alias"
    table_name = f"move_to_access_point_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    client = started_cluster.minio_client
    # The MinIO client refuses to name a bucket like an access point alias, boto3 does not.
    boto3_client = boto3.client(
        "s3",
        endpoint_url=f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}",
        aws_access_key_id=started_cluster.minio_access_key,
        aws_secret_access_key=started_cluster.minio_secret_key,
    )
    boto3_client.create_bucket(Bucket=alias_bucket)
    put_s3_file_content(started_cluster, source_key, data)
    last_modified = client.stat_object(bucket, source_key).last_modified

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_bucket=alias_bucket,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: node.contains_in_log(
            f"Not moving object {source_key}: the move destination is the object itself"
        )
    )
    assert int(node.query(f"SELECT count() FROM {table_name}_dst")) == 1
    assert client.stat_object(bucket, source_key).last_modified == last_modified
    assert read_s3_object(started_cluster, bucket, source_key) == data
    assert boto3_client.list_objects_v2(Bucket=alias_bucket)["KeyCount"] == 0


def test_unguarded_same_storage_move_deletes_only_the_copied_version(started_cluster):
    """A move inside the same bucket that preserves the path needs no destination guard, but its
    delete must still take only the version the copy consumed: a re-upload of the same bytes carries
    the same `ETag`, so nothing but the version tells the two generations apart."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    bucket = f"versioned-{token}"
    table_name = f"move_same_unguarded_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    data = b"1,2,3\n"
    client = started_cluster.minio_client
    client.make_bucket(bucket)
    client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
    put_s3_file_content(started_cluster, source_key, data, bucket=bucket)
    ingested_version = client.stat_object(bucket, source_key).version_id

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
        preserve_move_path=True,
        bucket=bucket,
    )
    moved_before = moved_objects(node)

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_COPY_FAILPOINT)
        # The copy is committed and the delete has not run yet. The same bytes under a new version
        # carry the `ETag` the ingested generation had, so only the version refuses this one.
        put_s3_file_content(started_cluster, source_key, data, bucket=bucket)
        rewritten_version = client.stat_object(bucket, source_key).version_id
        assert rewritten_version != ingested_version
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_COPY_FAILPOINT}")

    wait_until(lambda: moved_objects(node) > moved_before)
    assert count_minio_objects(started_cluster, bucket, processed_prefix) == 1
    # The generation that was ingested is gone; the newer one is still the object, not a version
    # hidden behind a delete marker.
    assert client.stat_object(bucket, source_key).version_id == rewritten_version
    assert read_s3_object(started_cluster, bucket, source_key) == data


def test_azure_move_source_rewrite_buffered_copy(started_cluster):
    """Buffered copy must pin read to source ETag and fail if source was rewritten."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"azure_move_rewrite_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    source_key = f"{files_path}/part.csv"
    destination_key = f"{processed_prefix}/part.csv"
    copied = b"1,2,3\n"
    rewritten = b"7,8,9\n"
    put_azure_file_content(started_cluster, source_key, copied)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        engine_name="AzureQueue",
        after_processing="move",
        move_to_prefix=processed_prefix,
    )

    node.query(f"SYSTEM ENABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}")
    try:
        create_mv(node, table_name, f"{table_name}_dst")
        wait_failpoint_paused(node, PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT)
        client = started_cluster.blob_service_client.get_blob_client(
            started_cluster.azurite_container, source_key
        )
        client.upload_blob(io.BytesIO(rewritten), overwrite=True)
    finally:
        node.query(
            f"SYSTEM DISABLE FAILPOINT {PAUSE_AFTER_MOVE_SOURCE_LOOKUP_FAILPOINT}"
        )

    # The move of the ingested generation is refused, so the replacement is read and archived instead.
    wait_until(
        lambda: node.query(
            f"SELECT column1, column2, column3 FROM {table_name}_dst ORDER BY ALL"
        )
        == "1\t2\t3\n7\t8\t9\n"
    )
    dest_client = started_cluster.blob_service_client.get_blob_client(
        started_cluster.azurite_container, destination_key
    )
    wait_until(lambda: dest_client.exists())
    assert dest_client.download_blob().readall() == rewritten
    # Without the read guard the retry would find a stale archive and leave the source as a collision.
    wait_until(lambda: not client.exists())


def test_azure_delete_refused_by_a_lease_is_not_a_changed_source(started_cluster):
    """A lease refuses the delete with 412, like a changed `ETag`, but the blob is the one that was read."""
    node = started_cluster.instances["instance"]
    token = generate_random_string().lower()
    table_name = f"azure_delete_leased_{token}"
    files_path = f"{table_name}_data"
    source_key = f"{files_path}/part.csv"
    put_azure_file_content(started_cluster, source_key, b"1,2,3\n")
    client = started_cluster.blob_service_client.get_blob_client(
        started_cluster.azurite_container, source_key
    )
    lease = client.acquire_lease()
    try:
        create_table(
            started_cluster,
            node,
            table_name,
            "unordered",
            files_path,
            engine_name="AzureQueue",
            after_processing="delete",
        )
        create_mv(node, table_name, f"{table_name}_dst")
        wait_until(
            lambda: node.query(f"SELECT count() FROM {table_name}_dst") == "1\n"
        )
        # A changed source would be read again on every poll.
        time.sleep(10)
        assert node.query(f"SELECT count() FROM {table_name}_dst") == "1\n"
        assert client.exists()
    finally:
        lease.release()


def test_move_after_processing_many_objects(started_cluster):
    """Smoke test for the concurrent move path: every destination must hold its own source's bytes."""
    node = started_cluster.instances["instance"]
    token = generate_random_string()
    table_name = f"move_many_{token}"
    files_path = f"{table_name}_data"
    processed_prefix = f"{token}_moved"
    files_num = 24
    source_data = {
        f"{files_path}/part_{i}.csv": f"{i},{i},{i}\n".encode()
        for i in range(files_num)
    }
    for key, data in source_data.items():
        put_s3_file_content(started_cluster, key, data)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        after_processing="move",
        move_to_prefix=processed_prefix,
    )
    create_mv(node, table_name, f"{table_name}_dst")

    wait_until(
        lambda: move_counts(
            started_cluster, "S3Queue", None, files_path, processed_prefix
        )
        == (files_num, 0),
        timeout=120,
    )
    moved = {
        obj.object_name: read_s3_object(
            started_cluster, started_cluster.minio_bucket, obj.object_name
        )
        for obj in started_cluster.minio_client.list_objects(
            started_cluster.minio_bucket, prefix=processed_prefix, recursive=True
        )
    }
    assert moved == {
        f"{processed_prefix}/{key.rsplit('/', 1)[1]}": data
        for key, data in source_data.items()
    }


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
@pytest.mark.parametrize("move_to", ["same_bucket", "another_bucket"])
@pytest.mark.parametrize("preserve_move_path", [True, False])
def test_move_after_processing_preserve_path(started_cluster, engine_name, move_to, preserve_move_path):
    node = started_cluster.instances["instance"]
    token = generate_random_string()
    table_name = f"move_after_processing_preserve_{engine_name}_{token}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    file_name = "a.csv"
    processed_prefix = "sink"
    processed_bucket = "sink-bucket" if move_to == "another_bucket" else None
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    generate_random_files(
        started_cluster,
        files_path,
        count=1,
        row_num=1,
        storage="s3" if engine_name == "S3Queue" else "azure",
        files=[(f"{files_path}/{file_name}", 0)],
    )

    if move_to == "another_bucket":
        if engine_name == "S3Queue":
            recreate_minio_bucket(started_cluster, processed_bucket)
        else:
            recreate_azurite_container(started_cluster, processed_bucket)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        engine_name=engine_name,
        after_processing="move",
        move_to_prefix=processed_prefix,
        move_to_bucket=processed_bucket,
        preserve_move_path=preserve_move_path,
    )
    create_mv(node, table_name, dst_table_name)

    expected_count = 1
    for _ in range(1000):
        count = int(node.query(f"SELECT count() FROM {dst_table_name}"))
        if count == expected_count:
            break
        time.sleep(0.1)

    assert int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count

    # With preserve_move_path=true, the moved object must live at exactly
    # `<processed_prefix>/<files_path>/<file_name>`.
    expected_key = f"{processed_prefix}/{files_path}/{file_name}" if preserve_move_path else f"{processed_prefix}/{file_name}"

    if engine_name == "S3Queue":
        src_bucket = started_cluster.minio_bucket
        count_objects = count_minio_objects
    else:
        src_bucket = started_cluster.azurite_container
        count_objects = count_azurite_blobs

    dst_bucket = processed_bucket if move_to == "another_bucket" else src_bucket

    expected_counts = {
        (dst_bucket, expected_key): 1,
        (dst_bucket, processed_prefix): 1,
        (src_bucket, files_path): 0,
    }
    counts = wait_for_object_counts(count_objects, started_cluster, expected_counts)
    assert counts == expected_counts


@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_auxiliary_zookeeper_keeper_path(started_cluster, engine_name):
    node = started_cluster.instances["instance"]
    table_name = f"aux_keeper_{engine_name.lower()}_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    files_num = 3
    row_num = 2
    keeper_suffix = f"/clickhouse/test_{table_name}"
    keeper_path_with_aux = f"{AUXILIARY_ZOOKEEPER_NAME}:{keeper_suffix}"

    storage = "s3" if engine_name == "S3Queue" else "azure"
    total_values = generate_random_files(
        started_cluster, files_path, files_num, row_num=row_num, storage=storage
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={"keeper_path": keeper_path_with_aux},
        engine_name=engine_name,
    )
    create_mv(node, table_name, dst_table_name)

    expected_count = files_num * row_num
    for _ in range(60):
        if int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count:
            break
        time.sleep(1)
    assert int(node.query(f"SELECT count() FROM {dst_table_name}")) == expected_count

    show_create = node.query(f"SHOW CREATE TABLE {table_name}")
    assert keeper_path_with_aux in show_create

    settings_table = (
        "system.s3_queue_settings"
        if engine_name == "S3Queue"
        else "system.azure_queue_settings"
    )
    keeper_setting = node.query(
        f"SELECT value FROM {settings_table} WHERE table = '{table_name}' AND name = 'keeper_path'"
    ).strip()
    assert keeper_setting == keeper_path_with_aux

    assert int(node.query(f"SELECT uniq(_path) FROM {dst_table_name}")) == files_num
    assert sorted(
        [
            list(map(int, l.split()))
            for l in node.query(
                f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3"
            ).splitlines()
        ]
    ) == sorted(total_values, key=lambda x: (x[0], x[1], x[2]))


def test_auxiliary_zookeeper_missing_configuration(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"aux_keeper_missing_{generate_random_string()}"
    files_path = f"{table_name}_data"
    keeper_path = f"unknown_keeper:/clickhouse/test_{table_name}"

    error = create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        expect_error=True,
    )

    assert "Unknown auxiliary ZooKeeper name" in error


@pytest.mark.parametrize("mode", ["unordered", "ordered"])
@pytest.mark.parametrize("engine_name", ["S3Queue", "AzureQueue"])
def test_failed_retry(started_cluster, mode, engine_name):
    node = started_cluster.instances["instance"]
    table_name = f"failed_retry_{mode}_{engine_name}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    file_path = f"{files_path}/trash_test.csv"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    retries_num = 3

    values = [
        ["failed", 1, 1],
    ]
    values_csv = (
        "\n".join((",".join(map(str, row)) for row in values)) + "\n"
    ).encode()
    if engine_name == "S3Queue":
        put_s3_file_content(started_cluster, file_path, values_csv)
    else:
        put_azure_file_content(started_cluster, file_path, values_csv)

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={
            "s3queue_loading_retries": retries_num,
            "keeper_path": keeper_path,
            "polling_max_timeout_ms": 5000,
            "polling_backoff_ms": 1000,
        },
        engine_name=engine_name,
    )
    create_mv(node, table_name, dst_table_name)

    failed_node_path = ""
    for _ in range(20):
        zk = started_cluster.get_kazoo_client("zoo1")
        failed_nodes = zk.get_children(f"{keeper_path}/failed/")
        if len(failed_nodes) > 0:
            assert len(failed_nodes) == 1
            failed_node_path = f"{keeper_path}/failed/{failed_nodes[0]}"
        time.sleep(1)

    assert failed_node_path != ""

    retries = 0
    for _ in range(20):
        data, stat = zk.get(failed_node_path)
        json_data = json.loads(data)
        print(f"Failed node metadata: {json_data}")
        assert json_data["file_path"] == file_path
        retries = int(json_data["retries"])
        if retries == retries_num:
            break
        time.sleep(1)

    assert retries == retries_num
    assert 0 == int(node.query(f"SELECT count() FROM {dst_table_name}"))


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_direct_select_file(started_cluster, mode):
    # Disabled keeper fault injection because this test uses direct select
    # from s3queue (not via MV), so it is difficult to retry "fault injected after operation" for commit(),
    # which we in fact do not want to retry, but in case of direct select this causes query failure.
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    table_name = f"direct_select_file_{mode}"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{mode}_{generate_random_string()}"
    files_path = f"{table_name}_data"
    file_path = f"{files_path}/test.csv"

    values = [
        [12549, 2463, 19893],
        [64021, 38652, 66703],
        [81611, 39650, 83516],
    ]
    values_csv = (
        "\n".join((",".join(map(str, row)) for row in values)) + "\n"
    ).encode()
    put_s3_file_content(started_cluster, file_path, values_csv)

    for i in range(3):
        create_table(
            started_cluster,
            node,
            f"{table_name}_{i + 1}",
            mode,
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
                "s3queue_processing_threads_num": 1,
                "enable_hash_ring_filtering": 0,
            },
        )

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_1").splitlines()
    ] == values

    if mode != "exclusive":
        for i in range(3):
            node.query(f"ALTER TABLE {table_name}_{i + 1} MODIFY SETTING commit_on_select=true")

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_1").splitlines()
    ] == (values if mode != "exclusive" else [])

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_2").splitlines()
    ] == []

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_3").splitlines()
    ] == []

    # New table with same zookeeper path
    create_table(
        started_cluster,
        node,
        f"{table_name}_4",
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            **({"commit_on_select": 1} if mode != "exclusive" else {}),
        },
    )

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_4").splitlines()
    ] == []

    # New table with different zookeeper path
    keeper_path = f"{keeper_path}_2"
    create_table(
        started_cluster,
        node,
        f"{table_name}_4",
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            **({"commit_on_select": 1} if mode != "exclusive" else {}),
        },
    )

    assert [
        list(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}_4").splitlines()
    ] == values

    values = [
        [1, 1, 1],
    ]
    values_csv = (
        "\n".join((",".join(map(str, row)) for row in values)) + "\n"
    ).encode()
    file_path = f"{files_path}/t.csv"
    put_s3_file_content(started_cluster, file_path, values_csv)

    if mode == "unordered":
        assert [
            list(map(int, l.split()))
            for l in node.query(f"SELECT * FROM {table_name}_4").splitlines()
        ] == values
    elif mode == "ordered":
        assert [
            list(map(int, l.split()))
            for l in node.query(f"SELECT * FROM {table_name}_4").splitlines()
        ] == []


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_direct_select_multiple_files(started_cluster, mode):
    # Disabled keeper fault injection because this test uses direct select
    # from s3queue (not via MV), so it is difficult to retry "fault injected after operation" for commit(),
    # which we in fact do not want to retry, but in case of direct select this causes query failure.
    node = started_cluster.instances["instance_no_keeper_fault_injection"]
    table_name = f"direct_select_multiple_files_{mode}"
    files_path = f"{table_name}_data"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "processing_threads_num": 3,
            **({"commit_on_select": 1} if mode != "exclusive" else {}),
        },
    )
    for i in range(5):
        rand_values = [[random.randint(0, 50) for _ in range(3)] for _ in range(10)]
        values_csv = (
            "\n".join((",".join(map(str, row)) for row in rand_values)) + "\n"
        ).encode()

        file_path = f"{files_path}/test_{i}.csv"
        put_s3_file_content(started_cluster, file_path, values_csv)

        assert [
            list(map(int, l.split()))
            for l in node.query(f"SELECT * FROM {table_name}").splitlines()
        ] == rand_values

    total_values = generate_random_files(started_cluster, files_path, 4, start_ind=5)
    assert {
        tuple(map(int, l.split()))
        for l in node.query(f"SELECT * FROM {table_name}").splitlines()
    } == set([tuple(i) for i in total_values])


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_streaming_to_view(started_cluster, mode):
    node = started_cluster.instances["instance"]
    table_name = f"streaming_to_view_{mode}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    total_values = generate_random_files(started_cluster, files_path, 10)
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    create_mv(node, table_name, dst_table_name)

    expected_values = set([tuple(i) for i in total_values])
    for i in range(10):
        selected_values = {
            tuple(map(int, l.split()))
            for l in node.query(
                f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY all"
            ).splitlines()
        }
        if selected_values == expected_values:
            break
        time.sleep(1)
    assert selected_values == expected_values


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_streaming_query_id_propagation(started_cluster, mode):
    node = started_cluster.instances["instance"]
    table_name = f"streaming_query_id_{mode}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    total_values = generate_random_files(started_cluster, files_path, 5)
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    create_mv(node, table_name, dst_table_name)

    expected_values = set([tuple(i) for i in total_values])
    for _ in range(20):
        selected_values = {
            tuple(map(int, l.split()))
            for l in node.query(
                f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY all"
            ).splitlines()
        }
        if selected_values == expected_values:
            break
        time.sleep(1)
    assert selected_values == expected_values

    node.query("SYSTEM FLUSH LOGS")

    # The streaming task runs in the MessageBrokerSchedulePool, which assigns a
    # query_id of the form `BgMBSchPool::<uuid>` to the task thread. This id is
    # propagated to the insert into dependent tables, so the parts written for
    # the destination table must carry it in system.part_log. Before the
    # propagation the query_id of these parts was empty.
    query_ids = (
        node.query(
            f"""
            SELECT DISTINCT query_id FROM system.part_log
            WHERE database = 'default' AND table = '{dst_table_name}'
                AND event_type = 'NewPart'
            """
        )
        .strip()
        .splitlines()
    )

    assert len(query_ids) > 0
    for query_id in query_ids:
        assert query_id.startswith("BgMBSchPool::"), query_id


@pytest.mark.parametrize("mode", AVAILABLE_MODES)
def test_streaming_to_many_views(started_cluster, mode):
    node = started_cluster.instances["instance"]
    table_name = f"streaming_to_many_views_{mode}"
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    files_path = f"{table_name}_data"

    loading_retries = 2
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "s3queue_loading_retries": loading_retries,
            "polling_backoff_ms": 0,
        },
    )

    tables_num = 10
    mv_tables = [f"{table_name}_{i + 1}_mv" for i in range(tables_num)]
    dst_tables = [f"{table_name}_{i + 1}_dst" for i in range(tables_num)]

    for i in range(tables_num):
        create_mv(node, table_name, dst_tables[i], mv_name=mv_tables[i])

    start_idx = [0]
    expect_files_num = [0]
    expect_rows_num = [0]
    files = []

    # ensure that streaming from S3 will be started only once all MVs has been created
    time.sleep(5)

    def generate_files(files_num=20, row_num=100, file_prefix="a"):
        files.extend(
            [
                (f"{files_path}/{file_prefix}_{i}.csv", i)
                for i in range(start_idx[0], start_idx[0] + files_num)
            ]
        )
        generate_random_files(
            started_cluster, files_path, files_num, files=files, row_num=row_num
        )
        start_idx[0] += files_num
        expect_files_num[0] += files_num
        expect_rows_num[0] += files_num * row_num

    def check(dst_tables, expect_rows_num, expect_files_num):
        for dst_table_name in dst_tables:

            def get_uniq_paths_count():
                return int(node.query(f"SELECT uniqExact(_path) FROM {dst_table_name}"))

            for _ in range(20):
                if get_uniq_paths_count() == expect_files_num:
                    break
                time.sleep(1)

            processed_files = node.query(
                f"SELECT distinct(_path) FROM {dst_table_name}"
            )
            missing_files = [
                x[0] for x in files if x[0] not in processed_files.strip().split("\n")
            ]
            assert (
                get_uniq_paths_count() == expect_files_num
            ), f"Missing files for {dst_table_name}: {missing_files}"

            def get_rows_count():
                return int(node.query(f"SELECT count() FROM {dst_table_name}"))

            for _ in range(20):
                if get_rows_count() == expect_rows_num:
                    break
                time.sleep(1)

            rows_count = get_rows_count()
            assert (
                expect_rows_num == rows_count
            ), f"Missing or extra data for {dst_table_name}: {rows_count} (expected: {expect_rows_num})"

    generate_files()
    check(dst_tables, expect_rows_num[0], expect_files_num[0])

    # Create incorrect destination table
    broken_dst_table = f"{table_name}_{expect_files_num[0] + 1}_dst"
    create_mv(
        node,
        table_name,
        broken_dst_table,
        mv_name=f"{table_name}_{expect_files_num[0] + 1}_mv",
        format="column1 String, column2 Array(UInt32)",
        create_dst_table_first=False,
    )

    log_line_offset = node.count_log_lines()

    generate_files(file_prefix="b")
    # there is no gurantee what is inserted to other MV because the insert is failed
    check([broken_dst_table], 0, 0)

    for i in range(20, 40):
        log_message = (
            f"File {files_path}/b_{i}.csv failed at try 2/2"
            if mode == "exclusive" else
            f"File {files_path}/b_{i}.csv failed at try 2/2, retries node exists: true"
        )

        node.wait_for_log_line(
            log_message,
            timeout=120,
            look_behind_lines=f"+{log_line_offset}",
        )

        for _ in range(10):
            if node.contains_in_log(log_message):
                break
            time.sleep(1)

        assert node.contains_in_log(
            log_message
        ), f"Cannot find log message 1 for path {files_path}/b_{i}.csv: {log_message}"
        log_message = (
            f"File {files_path}/b_{i}.csv failed to process and will not be retried"
        )
        assert node.contains_in_log(
            log_message
        ), f"Cannot find log message 2 for path {files_path}/b_{i}.csv: {log_message}"


def test_multiple_tables_meta_mismatch(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = "multiple_tables_meta_mismatch"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
        },
    )
    # check mode
    failed = False
    try:
        create_table(
            started_cluster,
            node,
            f"{table_name}_copy",
            "unordered",
            files_path,
            additional_settings={
                "keeper_path": keeper_path,
            },
        )
    except QueryRuntimeException as e:
        assert "Existing table metadata in ZooKeeper differs in engine mode" in str(e)
        failed = True

    assert failed is True

    # check columns
    try:
        create_table(
            started_cluster,
            node,
            f"{table_name}_copy",
            "ordered",
            files_path,
            format="column1 UInt32, column2 UInt32, column3 UInt32, column4 UInt32",
            additional_settings={
                "keeper_path": keeper_path,
            },
        )
    except QueryRuntimeException as e:
        assert "Existing table metadata in ZooKeeper differs in columns" in str(e)
        failed = True

    assert failed is True

    # check format
    try:
        create_table(
            started_cluster,
            node,
            f"{table_name}_copy",
            "ordered",
            files_path,
            format="column1 UInt32, column2 UInt32, column3 UInt32, column4 UInt32",
            additional_settings={
                "keeper_path": keeper_path,
            },
            file_format="TSV",
        )
    except QueryRuntimeException as e:
        assert "Existing table metadata in ZooKeeper differs in format name" in str(e)
        failed = True

    assert failed is True

    # create working engine
    create_table(
        started_cluster,
        node,
        f"{table_name}_copy",
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
        },
    )


def test_source_hash_after_upgrade(started_cluster):
    """A queue that an older version created gets the hash of its source in Keeper after the upgrade."""
    node = started_cluster.instances["instance_old"]
    keeper_path = f"/clickhouse/test_upgrade_{generate_random_string()}"

    def create_queue(name, bucket):
        return f"""
            CREATE TABLE {name} (x String)
            ENGINE = S3Queue('http://localhost:11111/{bucket}/upgrade/*', NOSIGN, 'CSV')
            SETTINGS mode = 'unordered', keeper_path = '{keeper_path}'
            """

    def get_source_hash():
        return node.query(
            f"SELECT JSONExtractString(value, 'source_hash') FROM system.zookeeper "
            f"WHERE path = '{keeper_path}' AND name = 'metadata'"
        ).strip()

    try:
        node.query(create_queue("queue", "test"))
        assert get_source_hash() == ""

        node.restart_with_latest_version()
        # Tables are loaded in the background, and a query to a table waits until it is loaded.
        node.query("DESCRIBE TABLE queue")
        assert get_source_hash() != ""

        # Now the source is checked: a queue of another bucket cannot use this `keeper_path`.
        error = node.query_and_get_error(create_queue("other", "other"))
        assert "differs in source" in error
        node.query(create_queue("same", "test"))
    finally:
        node.query("DROP TABLE IF EXISTS queue SYNC")
        node.query("DROP TABLE IF EXISTS same SYNC")
        node.restart_with_original_version()


def test_virtual_columns(started_cluster):
    start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    node = started_cluster.instances["instance"]
    table_name = f"test_s3queue_virtual_columns_{generate_random_string()}"
    # A unique path is necessary for repeatable tests
    keeper_path = f"/clickhouse/test_{table_name}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"

    total_values = generate_random_files(started_cluster, files_path, 1)
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    create_mv(
        node,
        table_name,
        dst_table_name,
        virtual_columns="_path String, _file String, _size UInt64, _time DateTime, _etag String",
    )
    expected_values = set([tuple(i) for i in total_values])
    for i in range(20):
        selected_values = {
            tuple(map(int, l.split()))
            for l in node.query(
                f"SELECT column1, column2, column3 FROM {dst_table_name}"
            ).splitlines()
        }
        if selected_values == expected_values:
            break
        time.sleep(1)
    assert selected_values == expected_values
    virtual_values = node.query(
        f"SELECT count(), _path, _file, _size, _time, _etag FROM {dst_table_name} GROUP BY _path, _file, _size, _time, _etag"
    ).splitlines()
    assert len(virtual_values) > 0
    (_, res_path, res_file, res_size, res_time, res_etag) = virtual_values[0].split("\t")
    finish_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    assert f"{files_path}/{res_file}" == res_path
    assert int(res_size) > 0
    assert start_time <= res_time
    assert res_time <= finish_time
    # _etag must be populated (issue #108605: it was declared but never filled, always empty)
    assert res_etag != ""


def test_virtual_column_tags(started_cluster):
    # _tags is S3-only: it requires a separate GetObjectTagging call and Azure's
    # getObjectMetadata does not expose blob tags.
    node = started_cluster.instances["instance"]
    table_name = f"test_s3queue_virtual_column_tags_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"

    total_values = generate_random_files(started_cluster, files_path, 1)

    # The single generated file is {files_path}/test_0.csv. Tag it before processing.
    object_key = f"{files_path}/test_0.csv"
    tags = Tags(for_object=True)
    tags["Database"] = "ClickHouse"
    tags["Team"] = "Core"
    started_cluster.minio_client.set_object_tags(
        started_cluster.minio_bucket, object_key, tags
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    # Build the destination table and MV directly: create_mv() splits virtual_columns on
    # "," and cannot express Map(String, String).
    node.query(
        f"""
        CREATE TABLE {dst_table_name}
        (column1 UInt32, column2 UInt32, column3 UInt32, _tags Map(String, String))
        ENGINE = MergeTree() ORDER BY column1;
        """
    )
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {table_name}_mv TO {dst_table_name} AS
        SELECT column1, column2, column3, _tags FROM {table_name};
        """
    )

    expected_values = set([tuple(i) for i in total_values])
    for _ in range(20):
        selected_values = {
            tuple(map(int, l.split()))
            for l in node.query(
                f"SELECT column1, column2, column3 FROM {dst_table_name}"
            ).splitlines()
        }
        if selected_values == expected_values:
            break
        time.sleep(1)
    assert selected_values == expected_values

    # _tags must be populated. Before the fix the queue read path never fetched
    # tags (it lists with with_tags = false), so _tags was always an empty map.
    res_tags = node.query(
        f"SELECT _tags['Database'], _tags['Team'] FROM {dst_table_name} LIMIT 1"
    ).strip()
    assert res_tags == "ClickHouse\tCore"


def test_virtual_column_tags_fetch_failure_is_accounted(started_cluster):
    # The on-demand _tags fetch runs after the file is claimed and appended to
    # processed_files, so a fetch failure (e.g. GetObjectTagging denied) must fail
    # the claimed file through the normal commit accounting instead of orphaning it.
    node = started_cluster.instances["instance"]
    table_name = f"test_s3queue_tags_fetch_failure_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"

    generate_random_files(started_cluster, files_path, 1)

    object_key = f"{files_path}/test_0.csv"
    tags = Tags(for_object=True)
    tags["Database"] = "ClickHouse"
    tags["Team"] = "Core"
    started_cluster.minio_client.set_object_tags(
        started_cluster.minio_bucket, object_key, tags
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
    )
    # Build the destination table and MV directly: create_mv() splits virtual_columns on
    # "," and cannot express Map(String, String).
    node.query(
        f"""
        CREATE TABLE {dst_table_name}
        (column1 UInt32, column2 UInt32, column3 UInt32, _tags Map(String, String))
        ENGINE = MergeTree() ORDER BY column1;
        """
    )

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_tags_fetch")
    try:
        node.query(
            f"""
            CREATE MATERIALIZED VIEW {table_name}_mv TO {dst_table_name} AS
            SELECT column1, column2, column3, _tags FROM {table_name};
            """
        )

        # The claimed file must be recorded as Failed (with the failpoint exception),
        # not silently orphaned. Before the fetch was moved after processed_files
        # accounting, the throw left processed_files empty, so commit() wrote no
        # Failed entry and the file was re-picked outside the retry/failure path.
        failed_seen = False
        for _ in range(60):
            node.query("SYSTEM FLUSH LOGS")
            failed_seen = 0 < int(
                node.query(
                    f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' "
                    f"and status = 'Failed' and exception ilike '%Failpoint-triggered tag fetch failure%'"
                )
            )
            if failed_seen:
                break
            time.sleep(1)
        assert failed_seen
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_tags_fetch")


def test_message_queue_disable_insertion_does_not_affect_s3queue(started_cluster):
    """Verify that message_queue_disable_insertion only affects Kafka/RabbitMQ/NATS,
    not S3Queue (since S3Queue.isMessageQueue() returns false)."""
    node = started_cluster.instances["instance"]
    table_name = f"mq_disable_insertion_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    try:
        # Enable message_queue_disable_insertion
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
            "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
        )
        node.restart_clickhouse()

        assert (
            "true"
            == node.query(
                "SELECT getServerSetting('message_queue_disable_insertion')"
            ).strip()
        )

        total_values = generate_random_files(started_cluster, files_path, 10)
        create_table(
            started_cluster,
            node,
            table_name,
            "ordered",
            files_path,
            additional_settings={"keeper_path": keeper_path},
        )
        create_mv(node, table_name, dst_table_name)

        expected_values = set([tuple(i) for i in total_values])
        for i in range(10):
            selected_values = {
                tuple(map(int, l.split()))
                for l in node.query(
                    f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY all"
                ).splitlines()
            }
            if selected_values == expected_values:
                break
            time.sleep(1)

        assert selected_values == expected_values
    finally:
        node.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
            "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
        )
        node.restart_clickhouse()
