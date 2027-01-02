import gzip
import json
import logging
import time
import uuid
from datetime import datetime
from multiprocessing.dummy import Pool

import pytest
from kazoo.exceptions import NoNodeError

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    generate_random_files,
    put_s3_file_content,
    create_table,
    create_mv,
    generate_random_string,
)
from helpers.config_cluster import minio_secret_key
from helpers.test_tools import assert_eq_with_retry

AVAILABLE_MODES = ["unordered", "ordered", "exclusive"]

# What a non-atomic metadata removal writes to its keeper_path, so a later CREATE can tell the
# path it abandons from a node it never created. Mirrors `drop_marker` in
# src/Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.cpp.
DROP_MARKER = b"ObjectStorageQueue: dropped"


@pytest.fixture(autouse=True)
def s3_queue_setup_teardown(started_cluster):
    instance = started_cluster.instances["instance"]
    instance_2 = started_cluster.instances["instance2"]
    instance_3 = started_cluster.instances["instance_without_keeper_fault_injection"]

    instance.query("DROP DATABASE IF EXISTS default; CREATE DATABASE default;")
    instance_2.query("DROP DATABASE IF EXISTS default; CREATE DATABASE default;")
    # instance_without_keeper_fault_injection was not reset between tests, so S3Queue
    # tables leaked from prior tests kept streaming and could consume a process-global
    # ONCE failpoint (e.g. object_storage_queue_fail_commit_after_success) before the
    # test that armed it committed. Reset it too so each test starts with no streamers.
    instance_3.query("DROP DATABASE IF EXISTS default; CREATE DATABASE default;")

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
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
                "configs/disable_streaming.xml",
                "configs/plain_rewritable_disk.xml",
            ],
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml",
                "configs/keeper_retries.xml",
                "configs/insert_deduplication.xml",
            ],
            stay_alive=True,
            cpu_limit=8,
        )
        cluster.add_instance(
            "instance2",
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml",
                "configs/keeper_retries.xml",
            ],
            with_minio=True,
            with_zookeeper=True,
            main_configs=[
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
                "configs/insert_deduplication.xml",
            ],
            stay_alive=True,
        )
        cluster.add_instance(
            "instance_without_keeper_fault_injection",
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
                "configs/disable_streaming.xml",
            ],
            user_configs=[
                "configs/users.xml",
                "configs/keeper_retries.xml",
                "configs/insert_deduplication.xml",
            ],
            stay_alive=True,
        )
        cluster.add_instance(
            "readonly_instance",
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
                "configs/disable_streaming.xml",
                "configs/read_only_mode.xml",
            ],
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml",
                "configs/keeper_retries.xml",
                "configs/insert_deduplication.xml",
            ],
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("mode", ["unordered", "ordered"])
def test_filtering_files(started_cluster, mode):
    node1 = started_cluster.instances["instance"]
    node2 = started_cluster.instances["instance2"]

    table_name = f"test_replicated_{mode}_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 100

    node1.query("DROP DATABASE IF EXISTS r")
    node2.query("DROP DATABASE IF EXISTS r")

    node1.query(
        f"CREATE DATABASE r ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node1')"
    )
    node2.query(
        f"CREATE DATABASE r ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node2')"
    )

    create_table(
        started_cluster,
        node1,
        table_name,
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "polling_backoff_ms": 0,
        },
        database_name="r",
    )

    files = [(f"{files_path}/test_{i}.csv", i) for i in range(0, files_to_generate)]
    generate_random_files(
        started_cluster,
        files_path,
        files_to_generate,
        start_ind=0,
        row_num=1,
        files=files,
    )
    incorrect_values = [
        ["failed", 1, 1],
    ]
    incorrect_values_csv = (
        "\n".join((",".join(map(str, row)) for row in incorrect_values)) + "\n"
    ).encode()

    failed_file = f"{files_path}/testz_fff.csv"
    put_s3_file_content(started_cluster, failed_file, incorrect_values_csv)

    create_mv(node1, f"r.{table_name}", dst_table_name)

    def get_count():
        return int(node1.query(f"SELECT count() FROM default.{dst_table_name}"))

    expected_rows = files_to_generate
    for _ in range(20):
        if expected_rows == get_count():
            break
        time.sleep(1)
    assert expected_rows == get_count()

    create_mv(node2, f"r.{table_name}", dst_table_name)
    for _ in range(20):
        if node2.contains_in_log(f"StorageS3Queue (r.{table_name}): Processed rows: 0"):
            break
        time.sleep(1)
    assert node2.contains_in_log(f"StorageS3Queue (r.{table_name}): Processed rows: 0")

    found_1_global = False
    found_2_global = False
    if mode == "unordered":
        is_unordered = True
    else:
        is_unordered = False

    for file in files:
        found_1 = node2.contains_in_log(
            f"StorageS3Queue (r.{table_name}): Skipping file {file[0]}: Processed"
        )
        found_1_global = found_1_global or found_1

        if is_unordered:
            found_2 = node2.contains_in_log(
                f"Will skip file {file[0]}: it should be processed by"
            )
            found_2_global = found_2_global or found_2
            assert found_1 or found_2, "Failed with file " + file[0]
        else:
            found_2 = False
            # Ordered mode with StartAfter does not re-list processed keys,
            # so "Skipping ... Processed" may never appear; no per-file assertion.

    assert found_1_global or not is_unordered  # unordered must see at least one skip-by-processed
    if is_unordered:
        assert found_2_global

    assert node2.contains_in_log(
        f"StorageS3Queue (r.{table_name}): Skipping file {failed_file}: Failed"
    ) or node1.contains_in_log(
        f"StorageS3Queue (r.{table_name}): Skipping file {failed_file}: Failed"
    )


@pytest.mark.parametrize("mode", ["exclusive", "unordered"])
def test_filtering_files_multinode(started_cluster, mode):
    node1 = started_cluster.instances["instance"]
    node2 = started_cluster.instances["instance2"]
    nodes = [node1, node2]

    table_name = f"test_replicated_{mode}_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 100

    for i, node in enumerate(nodes):
        node.query("DROP DATABASE IF EXISTS r")
        node.query(
            f"CREATE DATABASE r ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node{i+1}')"
        )
        create_table(
            started_cluster,
            node,
            table_name,
            mode,
            files_path if mode != "exclusive" else f"{files_path}{{replica}}",
            additional_settings={
                "keeper_path": keeper_path,
                "polling_min_timeout_ms": 100,
                "polling_max_timeout_ms": 100,
                "polling_backoff_ms": 0,
            },
            database_name="r",
        )

    chunk = files_to_generate//len(nodes)
    for i in range(len(nodes)):
        files_path_node = f"{files_path}node{i+1}" if mode == "exclusive" else files_path
        files = [(f"{files_path_node}/test_{i}.csv", i) for i in range(i*chunk, i*chunk + chunk)]
        generate_random_files(
            started_cluster,
            files_path_node,
            chunk,
            start_ind=i*chunk,
            row_num=1,
            files=files,
        )

    incorrect_values = [
        ["failed", 1, 1],
    ]
    incorrect_values_csv = (
        "\n".join((",".join(map(str, row)) for row in incorrect_values)) + "\n"
    ).encode()

    failed_files = []
    for i in range(len(nodes)):
        files_path_node = f"{files_path}node{i+1}" if mode == "exclusive" else files_path
        failed_files.append(f"{files_path_node}/testz_fff.csv")

    for failed_file in failed_files:
        put_s3_file_content(started_cluster, failed_file, incorrect_values_csv)

    for node in nodes:
        create_mv(node, f"r.{table_name}", dst_table_name)

    def get_count():
        query = f"SELECT count() FROM default.{dst_table_name}"
        return sum(int(node.query(query)) for node in nodes)

    expected_rows = files_to_generate
    for _ in range(20):
        if expected_rows == get_count():
            break
        time.sleep(1)
    assert expected_rows == get_count()

    if mode == "exclusive":
        log_line = lambda failed_file: f"StorageObjectStorageQueue({keeper_path}): File {failed_file} failed to process and will not be retried"
    else:
        log_line = lambda failed_file: f"StorageS3Queue (r.{table_name}): Skipping file {failed_file}: Failed"

    def failed_files_skipped():
        skips = [node.contains_in_log(log_line(failed_files[i])) for i, node in enumerate(nodes)]
        return all(skips) if mode == "exclusive" else any(skips)

    # The skip is logged by a later listing, on the node the hash ring assigns the file to.
    for _ in range(30):
        if failed_files_skipped():
            break
        time.sleep(1)
    assert failed_files_skipped()


def test_exclusive_replica_macro_after_restart(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_exclusive_restart_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    files_per_batch = 5

    # The replica name of the database is not what the server config resolves `{replica}` to.
    node.query("DROP DATABASE IF EXISTS r")
    node.query(
        f"CREATE DATABASE r ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node1')"
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "exclusive",
        f"{files_path}{{replica}}",
        additional_settings={
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "polling_backoff_ms": 0,
        },
        database_name="r",
    )
    create_mv(node, f"r.{table_name}", dst_table_name)

    # Processed files are kept only in memory and are read again after a restart, so count distinct files.
    processed_files_query = f"SELECT uniqExact(_path) FROM default.{dst_table_name}"

    generate_random_files(
        started_cluster, f"{files_path}node1", files_per_batch, row_num=1
    )
    assert_eq_with_retry(
        node, processed_files_query, f"{files_per_batch}\n", retry_count=60
    )

    node.restart_clickhouse()

    generate_random_files(
        started_cluster,
        f"{files_path}node1",
        files_per_batch,
        row_num=1,
        start_ind=files_per_batch,
    )
    assert_eq_with_retry(
        node, processed_files_query, f"{2 * files_per_batch}\n", retry_count=60
    )

    node.query("DROP DATABASE r")


def test_ordered_start_after_avoids_deep_relisting(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_start_after_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    initial_files = 1100

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 60000,
            "polling_max_timeout_ms": 60000,
            "polling_backoff_ms": 0,
        },
    )

    files = [(f"{files_path}/file_{i:04d}.csv", i) for i in range(initial_files)]
    generate_random_files(
        started_cluster,
        files_path,
        initial_files,
        start_ind=0,
        row_num=1,
        files=files,
    )

    create_mv(node, table_name, dst_table_name)

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    for _ in range(60):
        if initial_files == get_count():
            break
        time.sleep(1)
    assert initial_files == get_count()

    node.query(f"DROP TABLE {table_name}_mv SYNC")
    baseline_list_calls = int(
        node.query(
            "SELECT value FROM system.events WHERE name = 'S3ListObjects' SETTINGS system_events_show_zero_values=1"
        )
    )
    baseline_processed_files = int(
        node.query(
            "SELECT value FROM system.events WHERE name = 'ObjectStorageQueueProcessedFiles' SETTINGS system_events_show_zero_values=1"
        )
    )

    put_s3_file_content(
        started_cluster,
        f"{files_path}/file_{initial_files:04d}.csv",
        b"1,2,3\n",
    )

    create_mv(
        node,
        table_name,
        dst_table_name,
        create_dst_table_first=False,
        dst_table_exists=True,
    )

    expected_rows = initial_files + 1
    # Polling interval is configured to 60s for this test, so allow enough
    # time for the first post-restart polling cycle to process the new file.
    for _ in range(90):
        if expected_rows == get_count():
            break
        time.sleep(1)
    assert expected_rows == get_count(), f"Timed out waiting for {expected_rows} rows"

    list_calls_delta = int(
        node.query(
            "SELECT value FROM system.events WHERE name = 'S3ListObjects' SETTINGS system_events_show_zero_values=1"
        )
    ) - baseline_list_calls
    processed_files_delta = int(
        node.query(
            "SELECT value FROM system.events WHERE name = 'ObjectStorageQueueProcessedFiles' SETTINGS system_events_show_zero_values=1"
        )
    ) - baseline_processed_files

    # With StartAfter, the restart should list only the tail of the prefix.
    assert list_calls_delta <= 2, f"Unexpected S3 list call count: {list_calls_delta}"
    assert processed_files_delta == 1, f"Unexpected processed files count: {processed_files_delta}"


def test_failed_commit(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_failed_commit_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 1

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
        },
    )
    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=0, row_num=2
    )

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_commit")

    create_mv(node, table_name, dst_table_name)

    def check_failpoint():
        return node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Failed to process data: Code: 999. Coordination::Exception: Failed to commit processed files"
        )

    for _ in range(100):
        if check_failpoint():
            break
        time.sleep(1)

    assert check_failpoint()

    node.query("SYSTEM FLUSH LOGS")
    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
        )
    )

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    count_failed = int(
        node.count_in_log(
            f"StorageS3Queue (default.{table_name}): Failed to process data: Code: 999. Coordination::Exception: Failed to commit processed files"
        )
    )
    count = get_count()
    expected_rows = 2 * count_failed
    expected_rows_upper = 2 * (
        count_failed + 2
    )  # Could get more in between getting 'count_failed' and getting 'count'

    assert expected_rows <= count and count <= expected_rows_upper

    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_commit")

    processed = False
    for _ in range(100):
        node.query("SYSTEM FLUSH LOGS")
        processed = int(
            node.query(
                f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
            )
        )
        if processed == 1:
            break
        time.sleep(1)

    assert processed == 1
    assert 2 == int(
        node.query(
            f"SELECT rows_processed FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
        )
    )


def test_failure_in_the_middle(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_failure_in_the_middle_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    files_path = f"{table_name}_data"

    format = "column1 String, column2 String"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 10000,
            "polling_max_timeout_ms": 100,
            # Several chunks per file: the failpoint fires after the first one.
            "input_format_max_block_size_bytes": 100000,
        },
    )
    values = []
    num_rows = 1000
    for _ in range(num_rows):
        values.append(
            ["".join("a" for i in range(1000)), "".join("a" for i in range(1000))]
        )
    values_csv = (
        "\n".join((",".join(map(str, row)) for row in values)) + "\n"
    ).encode()

    file_name = f"{table_name}_file.csv"
    put_s3_file_content(started_cluster, f"{files_path}/{file_name}", values_csv)

    node.query(
        "SYSTEM ENABLE FAILPOINT object_storage_queue_fail_in_the_middle_of_file"
    )

    try:
        create_mv(node, table_name, dst_table_name, format=format)

        def check_failpoint():
            return node.contains_in_log(
                f"StorageS3Queue (default.{table_name}): Got an error while pulling chunk: Code: 1002. DB::Exception: Failed to read file. Processed rows:"
            )

        for _ in range(120):
            if check_failpoint():
                break
            time.sleep(1)

        assert check_failpoint()

        node.query("SYSTEM FLUSH LOGS")
        assert 0 == int(
            node.query(
                f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
            )
        )

        for _ in range(20):
            if 0 < int(
                node.query(
                    f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Failed' and exception ilike '%Failed to read file. Processed rows%'"
                )
            ):
                break
            time.sleep(1)

        assert 0 < int(
            node.query(
                f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Failed' and exception ilike '%Failed to read file. Processed rows%' and rows_processed < {num_rows}"
            )
        )

        assert 0 == int(node.query(f"SELECT count() FROM {dst_table_name}"))
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT object_storage_queue_fail_in_the_middle_of_file"
        )

    processed = False
    for _ in range(50):
        node.query("SYSTEM FLUSH LOGS")
        processed = int(
            node.query(
                f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
            )
        )
        if processed == 1:
            break
        time.sleep(1)

    assert processed == 1
    assert num_rows == int(
        node.query(
            f"SELECT rows_processed FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Processed'"
        )
    )
    node.query(f"DROP TABLE {dst_table_name} SYNC")


def test_macros_support(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_macros_{uuid.uuid4().hex[:8]}"
    files_path = f"{table_name}_data"

    node.query(
        f"""
        DROP DATABASE IF EXISTS a;
        DROP DATABASE IF EXISTS r;
        CREATE DATABASE a ENGINE=Atomic;
        CREATE DATABASE r ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node1');
        """
    )

    res = create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": "{table}/{uuid}",
        },
        database_name="a",
        expect_error=True,
    )

    assert "Macro 'uuid' in engine arguments is only supported" in res

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": "{table}/{uuid}",
        },
        database_name="r",
    )

    table_uuid = node.query(
        f"SELECT uuid FROM system.tables WHERE database = 'r' AND name = '{table_name}'"
    ).strip()
    keeper_path = f"/clickhouse/s3queue/{table_name}/{table_uuid}/"

    assert (
        node.query(
            f"SELECT count() > 0 FROM system.zookeeper WHERE path = '{keeper_path}'"
        )
        == "1\n"
    )
    assert f"keeper_path = \\'{table_name}/{{uuid}}\\'" in node.query(
        f"SHOW CREATE TABLE r.{table_name}"
    )


def test_disable_streaming(started_cluster):
    node = started_cluster.instances["instance"]

    table_name = f"test_disable_streaming_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 10

    assert (
        "false"
        == node.query("SELECT getServerSetting('s3queue_disable_streaming')").strip()
    )

    node.replace_in_config(
        "/etc/clickhouse-server/config.d/disable_streaming.xml",
        "0",
        "1",
    )
    node.query("SYSTEM RELOAD CONFIG")

    assert (
        "true"
        == node.query("SELECT getServerSetting('s3queue_disable_streaming')").strip()
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "processing_threads_num": 1,
            "keeper_path": keeper_path,
        },
    )

    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=0, row_num=1
    )

    create_mv(node, table_name, dst_table_name)

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Streaming is disabled, rescheduling next check in 5000 ms"
    )
    assert 0 == get_count()

    assert (
        "true"
        == node.query("SELECT getServerSetting('s3queue_disable_streaming')").strip()
    )

    node.replace_in_config(
        "/etc/clickhouse-server/config.d/disable_streaming.xml",
        "1",
        "0",
    )
    node.query("SYSTEM RELOAD CONFIG")

    assert (
        "false"
        == node.query("SELECT getServerSetting('s3queue_disable_streaming')").strip()
    )

    expected_rows = files_to_generate
    for _ in range(100):
        if expected_rows == get_count():
            break
        time.sleep(1)

    assert expected_rows == get_count()


def test_disable_insertion_and_mutation(started_cluster):
    node = started_cluster.instances["readonly_instance"]

    table_name = f"test_disable_insertion_and_mutation_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_to_generate = 10

    assert (
        "true"
        == node.query(
            "SELECT getServerSetting('disable_insertion_and_mutation')"
        ).strip()
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "processing_threads_num": 1,
            "keeper_path": keeper_path,
        },
    )

    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=0, row_num=1
    )

    create_mv(node, table_name, dst_table_name)

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Streaming is disabled, rescheduling next check in 5000 ms"
    )
    assert 0 == get_count()


def test_shutdown_logs(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = "test_shutdown_logs"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"
    files_path = f"{table_name}_data"
    files_to_generate = 10

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 5,
        },
    )
    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=0, row_num=100
    )
    create_mv(node, table_name, dst_table_name)
    start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    node.restart_clickhouse()

    def check_in_text_log(message, logger_name):
        return int(
            node.query(
                f"SELECT count() FROM system.text_log WHERE logger_name ilike '%{logger_name}%' and message ilike '%{message}%' and event_time >= toDateTime('{start_time}')"
            )
        )

    assert 1 == check_in_text_log("Shutting down storages", "Application")
    assert 1 == check_in_text_log(
        "Waiting for streaming to finish...", f"StorageS3Queue (default.{table_name})"
    )
    assert 1 == check_in_text_log(
        "Shut down storage", f"StorageS3Queue (default.{table_name})"
    )
    assert 1 == check_in_text_log("Shutting down system logs", "DatabaseCatalog")
    assert 0 == check_in_text_log("Shutting down system databases", "DatabaseCatalog")
    node.query(f"DROP TABLE {dst_table_name} SYNC")


def test_shutdown_order(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"test_shutdown_order_{generate_random_string()}"
    dst_table_name = f"a_{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    format = "column1 Int32, column2 String"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 5,
            "polling_max_timeout_ms": 100,
            "polling_min_timeout_ms": 100,
        },
    )

    def insert():
        files_to_generate = 10
        table_name_suffix = f"{uuid.uuid4()}"
        for i in range(files_to_generate):
            file_name = f"file_{table_name}_{table_name_suffix}_{i}.csv"
            s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
            node.query(
                f"INSERT INTO FUNCTION {s3_function} select number, randomString(100) FROM numbers(50000)"
            )

    insert()

    mv_table_name = f"{table_name}_mv"
    create_mv(
        node,
        table_name,
        dst_table_name,
        mv_name=mv_table_name,
        format=format,
        dst_table_engine=f"ReplicatedMergeTree('/clickhouse/tables/{table_name}', 'node')",
    )

    node.restart_clickhouse()

    node.query("SYSTEM FLUSH LOGS system.text_log")

    def check_in_text_log(message, logger_name):
        return int(
            node.query(
                f"SELECT count() FROM system.text_log WHERE logger_name ilike '%{logger_name}%' and message ilike '%{message}%'"
            )
        )

    assert 0 == check_in_text_log(
        "Failed to process data", f"StorageS3Queue(default.{table_name})"
    )

    node.query("SYSTEM FLUSH LOGS system.s3queue_log")

    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Failed'"
        )
    )
    new_table_name = f"{table_name}_new"
    new_mv_table_name = f"{new_table_name}_mv"
    node.query(f"DROP TABLE {mv_table_name} SYNC")
    node.query(f"RENAME TABLE {table_name} to {new_table_name}")

    create_mv(
        node,
        new_table_name,
        dst_table_name,
        mv_name=new_mv_table_name,
        format=format,
        dst_table_exists=True,
    )
    insert()
    time.sleep(0.1)

    node.restart_clickhouse()
    assert 0 == check_in_text_log(
        "Failed to process data", f"StorageS3Queue(default.{table_name})"
    )
    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Failed'"
        )
    )

    node.query(f"DROP TABLE {new_table_name} SYNC")
    node.query(f"DROP TABLE {dst_table_name} SYNC")


def test_cancel_during_commit_on_select(started_cluster):
    """
    With `commit_on_select=1` a SELECT goes through
    `ObjectStorageQueueSource::commit` (the `commit_once_processed` path)
    instead of the streaming `StorageObjectStorageQueue::commit`. A
    cancellation that interrupts an in-progress SELECT must not record the
    cancelled attempt as Failed in `system.s3queue_log` or burn the file's
    retry budget.

    The bug: the source observes a cancellation, throws
    `QUERY_WAS_CANCELLED`, the catch in `generate()` calls
    `commit(false, ..., QUERY_WAS_CANCELLED)`. Without the fix, the error
    code is dropped between `generate()` and `prepareCommitRequests`,
    `reduce_retry_count` stays true, and the file ends up logged as Failed.

    Uses the `object_storage_queue_cancel_in_generate` failpoint to trigger
    the cancellation deterministically — the failpoint fires inside
    `generateImpl` after at least one row has been read, marks the file as
    `Cancelled`, and throws `QUERY_WAS_CANCELLED`. Same code path as a real
    `KILL QUERY` reaching `isCancelled() == true` mid-file, without the
    timing fragility of having to interrupt a running query.

    Uses an instance without Keeper fault injection: with fault injection
    enabled, a KEEPER_EXCEPTION thrown from `commit()`'s `tryMulti` can
    supersede the original `QUERY_WAS_CANCELLED` (the catch in `generate()`
    calls `commit(false, ...)` whose own throw replaces the in-flight
    exception), confounding the cancellation signal we are asserting.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_cancel_commit_on_select_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    format = "column1 Int32, column2 String"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 100,
            "polling_min_timeout_ms": 100,
            "commit_on_select": 1,
            # Disable hash-ring batching so the FileIterator does not hold pre-fetched
            # file metadata after we throw from the failpoint. Without this, the
            # iterator destructor runs after the source has thrown, and the
            # file_metadata destructor hits a `checkProcessingOwnership` chassert.
            # See the same workaround in `test_failed_commit_after_success_select`.
            "enable_hash_ring_filtering": 0,
        },
    )

    # A single small file is enough — the failpoint fires after the first row.
    file_name = f"file_{table_name}_{uuid.uuid4()}.csv"
    s3_function = (
        f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/"
        f"{started_cluster.minio_bucket}/{files_path}/{file_name}',"
        f" 'minio', '{minio_secret_key}')"
    )
    node.query(
        f"INSERT INTO FUNCTION {s3_function} "
        f"select number, randomString(100) FROM numbers(100)"
    )

    node.query(
        "SYSTEM ENABLE FAILPOINT object_storage_queue_cancel_in_generate"
    )
    try:
        # The SELECT MUST throw QUERY_WAS_CANCELLED via the failpoint. Assert this
        # explicitly so that if the failpoint silently does not fire (and the SELECT
        # returns normally), the test fails instead of trivially passing the
        # `Failed count == 0` check below.
        error = node.query_and_get_error(f"SELECT count() FROM {table_name}")
        assert "QUERY_WAS_CANCELLED" in error, (
            f"Expected QUERY_WAS_CANCELLED from failpoint, got: {error}"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT object_storage_queue_cancel_in_generate"
        )

    node.query("SYSTEM FLUSH LOGS system.s3queue_log")

    assert 0 == int(
        node.query(
            f"SELECT count() FROM system.s3queue_log "
            f"WHERE table = '{table_name}' and status = 'Failed'"
        )
    )

    node.query(f"DROP TABLE {table_name} SYNC")


def test_shutdown_dedup_off_no_duplicates(started_cluster):
    """
    With `deduplication_v2 = 0` (or `deduplicate_blocks_in_dependent_materialized_views = 0`)
    a mid-file shutdown must NOT abort the in-flight file. Without dedup, retrying a file
    on restart would duplicate any rows already inserted before shutdown, so the source
    preserves the old contract of reading the in-flight file to EOF before exiting.

    Uses the `object_storage_queue_sleep_in_generate` failpoint to park the source
    in `generateImpl` after the first row of a file, then issues a server restart so
    `shutdown_called` is set while the file is still in `Processing` state. On the
    next loop iteration the source enters the shutdown branch in the dedup-off
    configuration; the gate must keep reading to EOF instead of throwing.

    Asserts the destination has exactly `files * rows_per_file` rows after restart:
    - With the gate: file finishes, marked Processed, no retry, exact row count.
    - Without the gate (regression): file marked Cancelled, retried on restart,
      partial-write rows duplicated, destination > expected row count.

    Uses an instance without Keeper fault injection: a fault-induced commit
    failure could trigger an unrelated retry of an already-inserted file under
    `deduplication_v2 = 0`, inflating the row count and confounding the strict
    `actual_rows == expected_rows` assertion that is the regression signal.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_shutdown_dedup_off_{generate_random_string()}"
    dst_table_name = f"a_{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    format = "column1 Int32, column2 String"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 100,
            "polling_min_timeout_ms": 100,
            "deduplication_v2": 0,
        },
    )

    # One file large enough to require multiple `reader->pull` calls — so the
    # failpoint sleep below lands BETWEEN pulls (file still in Processing state
    # when shutdown is observed at the top of the next loop iteration). With
    # default `max_block_size = 65536`, 500000 rows means ~8 pulls per file.
    files_to_generate = 1
    rows_per_file = 500000
    table_name_suffix = f"{uuid.uuid4()}"
    for i in range(files_to_generate):
        file_name = f"file_{table_name}_{table_name_suffix}_{i}.csv"
        s3_function = (
            f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/"
            f"{started_cluster.minio_bucket}/{files_path}/{file_name}',"
            f" 'minio', '{minio_secret_key}')"
        )
        node.query(
            f"INSERT INTO FUNCTION {s3_function} "
            f"select number, randomString(100) FROM numbers({rows_per_file})"
        )

    expected_rows = files_to_generate * rows_per_file

    # Enable the failpoint *before* streaming starts so the source parks inside
    # generateImpl on the first file with at least one row read. Wrapped in
    # try/finally so that if the `parked` wait below times out (failpoint
    # enabled but never fired), the failpoint is cleared instead of leaking to
    # later tests in the module. After a successful `restart_clickhouse()` the
    # failpoint state is wiped with the server process, so the disable is a
    # safe no-op on the happy path.
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        mv_table_name = f"{table_name}_mv"
        create_mv(
            node,
            table_name,
            dst_table_name,
            mv_name=mv_table_name,
            format=format,
        )

        # Wait deterministically for the failpoint to park the source mid-file.
        # `object_storage_queue_sleep_in_generate` fires after `processed_rows > 0`,
        # i.e. after the first chunk has been pulled. Polling
        # `system.s3queue_metadata_cache` for a file in `Processing` state with
        # rows already counted means the source is currently sleeping at the
        # failpoint — `restart_clickhouse()` after this point reliably enters the
        # dedup-off shutdown branch this PR protects. Without the wait, a
        # fixed-duration sleep can fire restart before streaming has scheduled,
        # making the test pass trivially.
        deadline = time.time() + 30
        parked = False
        while time.time() < deadline:
            in_progress = int(
                node.query(
                    f"SELECT count() FROM system.s3queue_metadata_cache "
                    f"WHERE zookeeper_path ilike '%{table_name}%' "
                    f"AND status = 'Processing' AND rows_processed > 0"
                )
            )
            if in_progress >= 1:
                parked = True
                break
            time.sleep(0.1)
        assert parked, (
            "object_storage_queue_sleep_in_generate failpoint did not park the "
            "source within 30s — test cannot exercise the dedup-off shutdown path."
        )
        node.restart_clickhouse()
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate"
        )

    # Wait for all files to reach Processed state after the restart.
    processed = 0
    for _ in range(120):
        node.query("SYSTEM FLUSH LOGS system.s3queue_log")
        processed = int(
            node.query(
                f"SELECT count() FROM system.s3queue_log "
                f"WHERE table = '{table_name}' and status = 'Processed'"
            )
        )
        if processed >= files_to_generate:
            break
        time.sleep(1)
    assert processed >= files_to_generate, (
        f"Only {processed}/{files_to_generate} files reached Processed state"
    )

    # No duplicates: destination row count must equal exactly the inserted count.
    actual_rows = int(node.query(f"SELECT count() FROM {dst_table_name}"))
    assert actual_rows == expected_rows, (
        f"Expected {expected_rows} rows in destination, got {actual_rows} "
        f"(diff: {actual_rows - expected_rows})"
    )

    node.query(f"DROP TABLE {mv_table_name} SYNC")
    node.query(f"DROP TABLE {table_name} SYNC")
    node.query(f"DROP TABLE {dst_table_name} SYNC")


@pytest.mark.parametrize("mode", ["unordered", "ordered", "exclusive"])
@pytest.mark.parametrize("limit", [1, 9999999999])
def test_mv_settings(started_cluster, mode, limit):
    node = started_cluster.instances["instance"]
    table_name = f"test_mv_settings_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    if limit == 9999999999:
        expected_parts_num = 1
    else:
        expected_parts_num = 1

    format = "column1 String"
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 0,
            "polling_min_timeout_ms": 0,
            "min_insert_block_size_rows_for_materialized_views": limit,
            "min_insert_block_size_bytes_for_materialized_views": limit,
        },
    )

    num_rows = 10
    files_to_generate = 5

    def insert():
        table_name_suffix = f"{uuid.uuid4()}"
        for i in range(files_to_generate):
            file_name = f"file_{table_name}_{table_name_suffix}_{i}.csv"
            s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
            node.query(
                f"INSERT INTO FUNCTION {s3_function} select randomString(10) FROM numbers({num_rows})"
            )

    insert()

    mv_table_name = f"{table_name}_mv"
    create_mv(
        node,
        table_name,
        dst_table_name,
        mv_name=mv_table_name,
        format=format,
    )
    node.query(f"SYSTEM STOP MERGES {dst_table_name}")

    # All inserted rows must land in the destination before the part-count check.
    expected_rows = num_rows * files_to_generate
    assert_eq_with_retry(
        node,
        f"SELECT count() FROM {dst_table_name}",
        str(expected_rows),
        retry_count=120,
        sleep_time=0.5,
    )

    assert expected_parts_num == int(
        node.query(
            f"SELECT count() FROM system.parts WHERE table = '{dst_table_name}' AND level = 0"
        )
    )


def test_detach_attach_table(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"test_detach_attach_table_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    mv_table_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    format = "column1 Int32, column2 String"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 0,
            "polling_min_timeout_ms": 0,
        },
    )

    node.query(f"DETACH TABLE {table_name}")
    node.query(f"ATTACH TABLE {table_name}")

    num_rows = 10000
    file_count = [0]

    def insert():
        table_name_suffix = f"{uuid.uuid4()}"
        file_count[0] += 1
        file_name = f"file_{table_name}_{table_name_suffix}_{file_count[0]}.csv"
        s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
        node.query(
            f"INSERT INTO FUNCTION {s3_function} select number, randomString(100) FROM numbers({num_rows})"
        )

    insert()

    create_mv(
        node,
        table_name,
        dst_table_name,
        mv_name=mv_table_name,
        format=format,
    )

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    for _ in range(20):
        if num_rows == get_count():
            break
        time.sleep(1)

    assert num_rows == get_count()


def test_failed_startup(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"test_failed_startup_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    format = "column1 Int32, column2 String"
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_startup")
    assert "Failed to startup" in create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        expect_error=True,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 0,
            "polling_min_timeout_ms": 0,
        },
    )
    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_startup")

    zk = started_cluster.get_kazoo_client("zoo1")

    # Wait for table data to be removed.
    uuid = node.query(
        f"select uuid from system.tables where name = '{table_name}'"
    ).strip()
    wait_message = f"StorageObjectStorageQueue({keeper_path}): Table '{uuid}' has been removed from the registry"
    wait_message_2 = (
        f"StorageObjectStorageQueue({keeper_path}): Table is unregistered after retry"
    )
    for _ in range(50):
        if node.contains_in_log(wait_message) or node.contains_in_log(wait_message_2):
            break
        time.sleep(1)
    assert node.contains_in_log(wait_message) or node.contains_in_log(wait_message_2)

    try:
        zk.get(f"{keeper_path}")
        assert False
    except NoNodeError:
        pass

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "polling_max_timeout_ms": 0,
            "polling_min_timeout_ms": 0,
        },
    )

    assert len(zk.get(f"{keeper_path}")) > 0


LOGICAL_ERROR_MARKER = "Logical error: 'Files metadata is empty'"


def assert_reports_table_is_dropped(node, table_name, database_name="default"):
    """Every user-facing entry point that needs the queue metadata must report
    TABLE_IS_DROPPED, and none of them may abort the server."""
    qualified = f"{database_name}.{table_name}"
    for query in (
        f"SELECT count() FROM {qualified} SETTINGS stream_like_engine_allow_direct_select=1",
        f"SYSTEM FLUSH OBJECT STORAGE QUEUE {qualified} PATH 'x'",
        f"ALTER TABLE {qualified} MODIFY SETTING polling_min_timeout_ms=555",
    ):
        error = node.query_and_get_error(query)
        assert "TABLE_IS_DROPPED" in error, f"{query} -> {error}"

    assert node.query("SELECT 1") == "1\n"
    # A query-level error alone is satisfied by many unrelated failures, so pin the
    # absence of the abort itself. The table name is unique per invocation, and the
    # log is shared, so match the marker together with it.
    assert not node.contains_in_log(LOGICAL_ERROR_MARKER)
    assert not node.contains_in_log("Received signal Segmentation fault")


def test_select_after_failed_startup(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"test_select_after_failed_startup_{generate_random_string()}"

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_startup")
    try:
        assert "Failed to startup" in create_table(
            started_cluster,
            node,
            table_name,
            "unordered",
            f"{table_name}_data",
            format="column1 UInt32, column2 String",
            expect_error=True,
            additional_settings={"keeper_path": f"/clickhouse/test_{table_name}"},
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_startup")

    # startup() reset the metadata handle, but nothing rolled the catalog entry back.
    assert (
        node.query(f"SELECT count() FROM system.tables WHERE name = '{table_name}'")
        == "1\n"
    )

    assert_reports_table_is_dropped(node, table_name)


def test_rename_after_failed_startup(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    database = f"rename_after_failed_startup_{suffix}"
    renamed_database = f"{database}_renamed"
    failed = f"failed_{suffix}"
    healthy = f"healthy_{suffix}"

    node.query(f"CREATE DATABASE {database} ENGINE = Atomic")
    try:
        create_table(
            started_cluster,
            node,
            healthy,
            "unordered",
            f"{healthy}_data",
            database_name=database,
        )
        node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_startup")
        try:
            assert "Failed to startup" in create_table(
                started_cluster,
                node,
                failed,
                "unordered",
                f"{failed}_data",
                database_name=database,
                expect_error=True,
            )
        finally:
            node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_startup")

        # Precondition: the failed table stays attached but is no longer registered.
        assert node.contains_in_log(
            f"StreamingStorageRegistry: Unregistered table: {database}.{failed}"
        )

        node.query(f"RENAME TABLE {database}.{failed} TO {database}.{failed}_2")
        node.query(f"RENAME DATABASE {database} TO {renamed_database}")
        uuids = dict(
            row.split("\t")
            for row in node.query(
                f"SELECT name, uuid FROM system.tables WHERE database = '{renamed_database}'"
            ).splitlines()
        )
        node.query(
            f"EXCHANGE TABLES {renamed_database}.{failed}_2 AND {renamed_database}.{healthy}"
        )

        assert (
            node.query(
                f"SELECT name, uuid FROM system.tables WHERE database = '{renamed_database}' ORDER BY name"
            )
            == f"{failed}_2\t{uuids[healthy]}\n{healthy}\t{uuids[failed + '_2']}\n"
        )
        # The running table is still tracked under each new name.
        assert node.contains_in_log(
            f"StreamingStorageRegistry: Renamed table: {database}.{healthy}"
        )
        assert node.contains_in_log(
            f"StreamingStorageRegistry: Renamed table: {renamed_database}.{healthy} ({uuids[healthy]})"
            f" -> {renamed_database}.{failed}_2 ({uuids[healthy]})"
        )
    finally:
        node.query(f"DROP DATABASE IF EXISTS {database} SYNC")
        node.query(f"DROP DATABASE IF EXISTS {renamed_database} SYNC")

    assert node.query("SELECT 1") == "1\n"
    assert not node.contains_in_log(f"Table with storage id {database}.{failed}")


def test_select_after_failed_drop(started_cluster):
    node = started_cluster.instances["instance"]
    suffix = generate_random_string()
    table_name = f"test_select_after_failed_drop_{suffix}"
    database_name = f"db_{table_name}"

    node.query(
        f"CREATE DATABASE {database_name} ENGINE = Atomic SETTINGS disk = 'plain_rw'"
    )
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        f"{table_name}_data",
        format="column1 UInt32, column2 String",
        database_name=database_name,
        additional_settings={"keeper_path": f"/clickhouse/test_{table_name}"},
    )

    # DROP shuts the table down before the database detaches it, so a failure in
    # between leaves the table attached with its metadata handle already gone.
    node.query(
        "SYSTEM ENABLE FAILPOINT plain_object_storage_write_fail_on_directory_create"
    )
    try:
        assert "FAULT_INJECTED" in node.query_and_get_error(
            f"DROP TABLE {database_name}.{table_name}"
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT plain_object_storage_write_fail_on_directory_create"
        )

    assert (
        node.query(
            f"SELECT count() FROM system.tables "
            f"WHERE database = '{database_name}' AND name = '{table_name}'"
        )
        == "1\n"
    )

    assert_reports_table_is_dropped(node, table_name, database_name)


def test_select_racing_drop(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"test_select_racing_drop_{generate_random_string()}"
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        f"{table_name}_data",
        format="column1 UInt32, column2 String",
        additional_settings={"keeper_path": f"/clickhouse/test_{table_name}"},
    )

    # DROP shuts the storage down without waiting for readers. Hold the SELECT in `read()`, after it
    # opened the table and before it takes the metadata handle, until the DROP has returned.
    failpoint = "object_storage_queue_pause_in_direct_select"
    node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")
    try:
        select = node.get_query_request(
            f"SELECT count() FROM {table_name} SETTINGS stream_like_engine_allow_direct_select=1"
        )
        node.query(f"SYSTEM WAIT FAILPOINT {failpoint} PAUSE")
        # Not SYNC: that waits for the paused SELECT to release the table.
        node.query(f"DROP TABLE {table_name}")
    finally:
        node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # A clean result would mean the SELECT read the metadata of a dropped table.
    _, error = select.get_answer_and_error()
    assert "TABLE_IS_DROPPED" in error, error

    assert node.query("SELECT 1") == "1\n"
    assert not node.contains_in_log(LOGICAL_ERROR_MARKER)


def test_drop_when_registry_is_gone(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_registry_gone_{uuid.uuid4().hex[:8]}"
    db_name = f"db_{table_name}"
    keeper_path = f"/clickhouse/test_{table_name}"

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(f"CREATE DATABASE {db_name}")
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        f"{table_name}_data",
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )

    zk = started_cluster.get_kazoo_client("zoo1")
    assert zk.exists(f"{keeper_path}/registry") is not None

    # Another server sharing this keeper_path removes the whole subtree once it is the last one
    # to unregister, so this is the state its drop leaves behind for a table still live here.
    zk.delete(keeper_path, recursive=True)

    node.query(f"DROP DATABASE {db_name} SYNC")

    assert node.query("SELECT 1").strip() == "1"
    assert (
        node.query(
            f"SELECT count() FROM system.tables WHERE database = '{db_name}'"
        ).strip()
        == "0"
    )
    assert node.contains_in_log(f"registry {keeper_path}/registry does not exist")


def test_no_registration_while_metadata_is_removed(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    node2 = started_cluster.instances["instance2"]

    suffix = uuid.uuid4().hex[:8]
    db_name = f"db_drop_lock_{suffix}"
    keeper_path = f"/clickhouse/test_drop_lock_{suffix}"
    table_1 = f"t1_{suffix}"
    table_2 = f"t2_{suffix}"

    zk = started_cluster.get_kazoo_client("zoo1")

    for instance in (node, node2):
        instance.query(f"DROP DATABASE IF EXISTS {db_name}")
        instance.query(f"CREATE DATABASE {db_name}")

    create_table(
        started_cluster,
        node,
        table_1,
        "unordered",
        f"data_{suffix}",
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )

    failpoints = [
        # The atomic removal is one version-checked request and cannot be interleaved, so the
        # non-atomic path is what needs the lock and what this test drives.
        "object_storage_queue_unregister_without_remove_recursive",
        "object_storage_queue_unregister_after_drop_lock",
        "object_storage_queue_unregister_before_final_multi",
    ]
    for failpoint in failpoints:
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")

    try:
        drop = Pool(1).apply_async(
            lambda: node.query(f"DROP TABLE {db_name}.{table_1} SYNC", timeout=180)
        )

        # The lock is taken and the subtree is still intact, so a registration coming from
        # another server gets as far as the registry write and has to be refused there.
        node.query(
            "SYSTEM WAIT FAILPOINT object_storage_queue_unregister_after_drop_lock PAUSE",
            timeout=60,
        )
        assert zk.exists(f"{keeper_path}/drop") is not None
        assert zk.exists(f"{keeper_path}/metadata") is not None

        # Registrations are stored in the data of this one node, so its bytes and version are
        # what say whether one was added. They name tables by uuid, never by table name.
        registry_before, stat_before = zk.get(f"{keeper_path}/registry")

        error = create_table(
            started_cluster,
            node2,
            table_2,
            "unordered",
            f"data_{suffix}",
            additional_settings={"keeper_path": keeper_path},
            database_name=db_name,
            expect_error=True,
        )
        # A CREATE that died before it got to the registry would also return an error, so the
        # error has to name the lock, and the registry has to be untouched.
        assert "Coordination::Exception" in error, error
        assert f"{keeper_path}/drop" in error, error
        registry_after, stat_after = zk.get(f"{keeper_path}/registry")
        assert registry_after == registry_before, (registry_before, registry_after)
        assert stat_after.version == stat_before.version

        # The registry is one of the children the sweep removes, and it removes them in
        # unspecified batches, so "registry gone, metadata still there" is a state a real
        # interrupted removal passes through. The live table has an ephemeral node under the
        # registry, hence the recursive delete.
        zk.delete(f"{keeper_path}/registry", recursive=True)
        # A registration that has to create the registry from scratch takes the other branch of
        # the write, and only reaches it while the metadata is still there.
        assert zk.exists(f"{keeper_path}/metadata") is not None
        assert zk.exists(f"{keeper_path}/registry") is None

        error = create_table(
            started_cluster,
            node2,
            f"{table_2}_absent",
            "unordered",
            f"data_{suffix}",
            additional_settings={"keeper_path": keeper_path},
            database_name=db_name,
            expect_error=True,
        )
        message = error.split("Stack trace:")[0]
        assert "Coordination::Exception" in error, error
        assert f"{keeper_path}/drop" in error, error
        # A CREATE refused for finding the path unusable never got as far as the lock, so that
        # wording appearing here would mean this arm proves nothing about the fence.
        assert "is not this table's" not in message, message
        assert zk.exists(f"{keeper_path}/registry") is None

        node.query(
            "SYSTEM NOTIFY FAILPOINT object_storage_queue_unregister_after_drop_lock"
        )
        node.query(
            "SYSTEM WAIT FAILPOINT object_storage_queue_unregister_before_final_multi PAUSE",
            timeout=60,
        )
        # The children are gone by now and the lock is still held, so no registration can slip
        # into a path whose contents have already been removed.
        assert zk.exists(f"{keeper_path}/metadata") is None
        assert zk.exists(f"{keeper_path}/drop") is not None

        node.query(
            "SYSTEM NOTIFY FAILPOINT object_storage_queue_unregister_before_final_multi"
        )
        drop.get(timeout=180)
    finally:
        for failpoint in failpoints:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    assert zk.exists(keeper_path) is None
    # node2's refused registration must leave nothing behind in its metadata factory: the path is
    # free now, so a table with different immutable metadata has to be able to take it.
    create_table(
        started_cluster,
        node2,
        f"{table_2}_after",
        "ordered",
        f"data_{suffix}",
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None
    for instance in (node, node2):
        assert instance.query("SELECT 1").strip() == "1"
        instance.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_create_at_existing_keeper_path(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    zk = started_cluster.get_kazoo_client("zoo1")

    suffix = uuid.uuid4().hex[:8]
    table_name = f"t_existing_path_{suffix}"
    dst_table_name = f"a_{table_name}_dst"
    files_path = f"data_{suffix}"
    keeper_path = f"/clickhouse/test_existing_path_{suffix}"

    # The state an interrupted removal leaves: no children left, and the marker it wrote when it
    # took the drop lock. `test_drop_finishes_interrupted_metadata_removal` asserts a real removal
    # writes exactly this, so forging it here starts from a state the engine does reach.
    zk.create(keeper_path, DROP_MARKER, makepath=True)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
        },
    )
    for path in [
        "metadata",
        "processed",
        "failed",
        "processing",
        "persistent_processing",
    ]:
        assert zk.exists(f"{keeper_path}/{path}") is not None, path

    # A path that only got created is not proven usable, so let the table process a file.
    create_mv(node, table_name, dst_table_name)
    generate_random_files(started_cluster, files_path, 1, row_num=1)
    assert_eq_with_retry(node, f"SELECT count() FROM {dst_table_name}", "1")

    # An unmarked childless path carries no proof that this engine left it: `keeper_path` is taken
    # verbatim, so it can be a barrier or placeholder node another application owns. The CREATE
    # must refuse it and leave it exactly as it was, which is what it did before this recovery.
    keeper_path_unmarked = f"/clickhouse/test_existing_path_unmarked_{suffix}"
    zk.create(keeper_path_unmarked, makepath=True)
    stat_unmarked = zk.exists(keeper_path_unmarked)

    error = create_table(
        started_cluster,
        node,
        f"{table_name}_unmarked",
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path_unmarked},
        expect_error=True,
    )
    message = error.split("Stack trace:")[0]
    assert "is not this table's" in message, message
    assert keeper_path_unmarked in message, message
    stat_after = zk.exists(keeper_path_unmarked)
    assert stat_after is not None
    assert stat_after.version == stat_unmarked.version
    assert stat_after.czxid == stat_unmarked.czxid
    assert zk.exists(f"{keeper_path_unmarked}/metadata") is None

    # A path with children is not ours to touch: they can be another table's keeper_path
    # nested under this one, or the leftovers of a drop interrupted mid-sweep.
    keeper_path_2 = f"/clickhouse/test_existing_path_children_{suffix}"
    zk.create(keeper_path_2, makepath=True)
    zk.create(f"{keeper_path_2}/registry", b"")

    error = create_table(
        started_cluster,
        node,
        f"{table_name}_2",
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path_2},
        expect_error=True,
    )
    # The stack trace names libcxx templates like `default_delete`, so the wording below is
    # checked against the message alone.
    message = error.split("Stack trace:")[0]
    assert "is not this table's" in message, message
    assert keeper_path_2 in message, message
    # One of the states this covers is another table's live metadata, so the message must
    # not send an operator to delete the path.
    for advice in ["delete", "remove the path"]:
        assert advice not in message.lower(), message
    assert zk.exists(f"{keeper_path_2}/metadata") is None
    assert zk.exists(f"{keeper_path_2}/registry") is not None

    # A childless path holding data other than the marker was written by someone else, so the
    # CREATE must be refused and the data must survive.
    keeper_path_3 = f"/clickhouse/test_existing_path_data_{suffix}"
    zk.create(keeper_path_3, b"payload")

    error = create_table(
        started_cluster,
        node,
        f"{table_name}_3",
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path_3},
        expect_error=True,
    )
    message = error.split("Stack trace:")[0]
    assert "is not this table's" in message, message
    assert keeper_path_3 in message, message
    assert zk.get(keeper_path_3)[0] == b"payload"
    assert zk.exists(f"{keeper_path_3}/metadata") is None


def test_drop_finishes_interrupted_metadata_removal(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    zk = started_cluster.get_kazoo_client("zoo1")

    suffix = uuid.uuid4().hex[:8]
    db_name = f"db_interrupted_drop_{suffix}"
    table_name = f"t_{suffix}"
    files_path = f"data_{suffix}"
    keeper_path = f"/clickhouse/test_interrupted_drop_{suffix}"

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(f"CREATE DATABASE {db_name}")
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None

    failpoints = [
        # The atomic removal is one request and has no window to be interrupted in, so the
        # non-atomic path is what this test drives.
        "object_storage_queue_unregister_without_remove_recursive",
        "object_storage_queue_unregister_before_final_multi",
    ]
    for failpoint in failpoints:
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")

    try:
        drop = Pool(1).apply_async(
            lambda: node.query(f"DROP TABLE {db_name}.{table_name} SYNC", timeout=180)
        )

        node.query(
            "SYSTEM WAIT FAILPOINT object_storage_queue_unregister_before_final_multi PAUSE",
            timeout=60,
        )
        assert zk.exists(f"{keeper_path}/metadata") is None
        assert zk.exists(keeper_path) is not None
        assert zk.exists(f"{keeper_path}/drop") is not None
        # Written with the lock, before anything was removed, and it is what a CREATE at this path
        # looks for once the lock is gone.
        assert zk.get(keeper_path)[0] == DROP_MARKER

        # The removing session dies here, so its ephemeral lock is gone and the final multi
        # cannot remove the root together with it.
        zk.delete(f"{keeper_path}/drop")

        node.query(
            "SYSTEM NOTIFY FAILPOINT object_storage_queue_unregister_before_final_multi"
        )
        drop.get(timeout=180)
    finally:
        for failpoint in failpoints:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # The drop finished its own removal instead of abandoning the root.
    assert zk.exists(keeper_path) is None

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None
    node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_drop_finishes_metadata_removal_after_retry(started_cluster):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    zk = started_cluster.get_kazoo_client("zoo1")

    suffix = uuid.uuid4().hex[:8]
    db_name = f"db_retried_drop_{suffix}"
    table_name = f"t_{suffix}"
    files_path = f"data_{suffix}"
    keeper_path = f"/clickhouse/test_retried_drop_{suffix}"

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(f"CREATE DATABASE {db_name}")
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None

    failpoints = [
        "object_storage_queue_unregister_without_remove_recursive",
        "object_storage_queue_unregister_before_final_multi",
    ]
    for failpoint in failpoints:
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")

    retries_before = int(node.count_in_log("Table is unregistered after retry"))

    try:
        drop = Pool(1).apply_async(
            lambda: node.query(f"DROP TABLE {db_name}.{table_name} SYNC", timeout=180)
        )

        node.query(
            "SYSTEM WAIT FAILPOINT object_storage_queue_unregister_before_final_multi PAUSE",
            timeout=60,
        )
        assert zk.exists(f"{keeper_path}/metadata") is None
        assert zk.exists(keeper_path) is not None
        assert zk.get(keeper_path)[0] == DROP_MARKER

        # The session the removal runs on dies here, so its final multi fails with a hardware
        # error and the loop retries instead of reaching the `ZNONODE` exit. Keeper removes the
        # ephemeral lock with the session, which is why the retry finds the root childless.
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        for _ in range(120):
            if zk.exists(f"{keeper_path}/drop") is None:
                break
            time.sleep(0.5)
        assert zk.exists(f"{keeper_path}/drop") is None

        node.query(
            "SYSTEM NOTIFY FAILPOINT object_storage_queue_unregister_before_final_multi"
        )
        drop.get(timeout=180)
    finally:
        for failpoint in failpoints:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # The retry saw the registry it had already swept and finished removing the root, instead of
    # returning as if someone else had unregistered the table.
    assert zk.exists(keeper_path) is None
    # Without a retry the removal went through the `ZNONODE` exit, which the test above covers,
    # and this arm would prove nothing about the branch it is here for.
    assert int(node.count_in_log("Table is unregistered after retry")) > retries_before

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None
    node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


@pytest.mark.parametrize("interruption", ["lost_lock", "lost_session"])
def test_drop_keeps_a_path_it_no_longer_owns(started_cluster, interruption):
    """Both exits that finish an interrupted removal must leave a path that is not the leftover
    they marked: `keeper_path` is arbitrary, so by then it can hold someone else's node.
    `lost_lock` drives the exit taken when the final multi reports the lock gone, `lost_session`
    the one taken when the removal is retried on a new session."""
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    zk = started_cluster.get_kazoo_client("zoo1")

    suffix = uuid.uuid4().hex[:8]
    db_name = f"db_foreign_root_{suffix}"
    table_name = f"t_{suffix}"
    files_path = f"data_{suffix}"
    keeper_path = f"/clickhouse/test_foreign_root_{interruption}_{suffix}"
    # Anything a queue never wrote there. The removal must tell it from its own marker.
    foreign_data = b"not ObjectStorageQueue"

    node.query(f"DROP DATABASE IF EXISTS {db_name}")
    node.query(f"CREATE DATABASE {db_name}")
    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={"keeper_path": keeper_path},
        database_name=db_name,
    )
    assert zk.exists(f"{keeper_path}/metadata") is not None

    failpoints = [
        "object_storage_queue_unregister_without_remove_recursive",
        "object_storage_queue_unregister_before_final_multi",
    ]
    for failpoint in failpoints:
        node.query(f"SYSTEM ENABLE FAILPOINT {failpoint}")

    retries_before = int(node.count_in_log("Table is unregistered after retry"))
    kept_before = int(node.count_in_log(f"Did not remove {keeper_path}"))

    try:
        drop = Pool(1).apply_async(
            lambda: node.query(f"DROP TABLE {db_name}.{table_name} SYNC", timeout=180)
        )

        node.query(
            "SYSTEM WAIT FAILPOINT object_storage_queue_unregister_before_final_multi PAUSE",
            timeout=60,
        )
        assert zk.exists(f"{keeper_path}/metadata") is None
        assert zk.get(keeper_path)[0] == DROP_MARKER

        if interruption == "lost_lock":
            zk.delete(f"{keeper_path}/drop")
        else:
            # Keeper removes the ephemeral lock with the session, which is both what makes the
            # final multi fail with a hardware error and the signal that it already has.
            node.query("SYSTEM RECONNECT ZOOKEEPER")
            for _ in range(120):
                if zk.exists(f"{keeper_path}/drop") is None:
                    break
                time.sleep(0.5)
            assert zk.exists(f"{keeper_path}/drop") is None

        # The marked leftover is gone and an unrelated node holds the path, which is the state
        # both exits reach for once they resume.
        zk.delete(keeper_path)
        zk.create(keeper_path, foreign_data)

        node.query(
            "SYSTEM NOTIFY FAILPOINT object_storage_queue_unregister_before_final_multi"
        )
        drop.get(timeout=180)
    finally:
        for failpoint in failpoints:
            node.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")

    # The node someone else put there is still there, with its data untouched.
    assert zk.exists(keeper_path) is not None
    assert zk.get(keeper_path)[0] == foreign_data
    # Reached the exit and declined, rather than never getting there: without this the assertions
    # above also hold when nothing tried to remove the path at all.
    assert int(node.count_in_log(f"Did not remove {keeper_path}")) > kept_before
    # Only a retry reports this, so it is what tells the two exits apart.
    retries_after = int(node.count_in_log("Table is unregistered after retry"))
    assert (retries_after > retries_before) == (interruption == "lost_session")

    zk.delete(keeper_path)
    node.query(f"DROP DATABASE IF EXISTS {db_name} SYNC")


def test_create_or_replace_table(started_cluster):
    node1 = started_cluster.instances["instance"]
    node2 = started_cluster.instances["instance2"]

    table_name = f"test_rename_table_2_{uuid.uuid4().hex[:8]}"
    db_name = f"db_{table_name}"
    dst_table_name = f"{table_name}_dst"
    mv_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    node1.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node1')"
    )
    node2.query(
        f"CREATE DATABASE {db_name} ENGINE=Replicated('/clickhouse/databases/{table_name}', 'shard1', 'node2')"
    )

    create_table(
        started_cluster,
        node1,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "polling_backoff_ms": 0,
        },
        database_name=db_name,
    )
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")

    create_table(
        started_cluster,
        node1,
        table_name,
        "unordered",
        files_path,
        replace=True,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 200,
            "polling_backoff_ms": 0,
        },
        database_name=db_name,
    )

    create_mv(node1, f"{db_name}.{table_name}", dst_table_name, mv_name=mv_name)
    node2.query(f"SYSTEM SYNC DATABASE REPLICA {db_name}")


def test_persistent_processing_nodes_cleanup(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"max_persistent_processing_nodes_cleanup_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "polling_max_timeout_ms": 1000,
            "polling_backoff_ms": 1000,
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 10,
            "cleanup_interval_min_ms": 0,
            "cleanup_interval_max_ms": 0,
        },
    )

    zk = started_cluster.get_kazoo_client("zoo1")
    zk.create(f"{keeper_path}/processing/test", b"somedata")
    assert b"somedata" == zk.get(f"{keeper_path}/processing/test")[0]

    bucket_lock_path = f"{keeper_path}/buckets/0/lock"
    zk.create(bucket_lock_path, b"somedata")

    time.sleep(5)
    assert b"somedata" == zk.get(f"{keeper_path}/processing/test")[0]
    assert b"somedata" == zk.get(bucket_lock_path)[0]
    time.sleep(10)
    try:
        zk.get(f"{keeper_path}/processing/test")[0]
        assert False
    except NoNodeError:
        pass
    try:
        zk.get(bucket_lock_path)
        assert False
    except NoNodeError:
        pass


def test_persistent_processing(started_cluster):
    node = started_cluster.instances["instance"]
    table_name = f"max_persistent_processing_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    mv_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    format = "a Int32, b String"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 10,
            "cleanup_interval_min_ms": 100,
            "cleanup_interval_max_ms": 500,
            "polling_max_timeout_ms": 1000,
            "polling_backoff_ms": 100,
        },
    )
    file_name = f"file_{table_name}.csv"
    s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
    node.query(
        f"INSERT INTO FUNCTION {s3_function} select number, randomString(100) FROM numbers(10)"
    )

    zk = started_cluster.get_kazoo_client("zoo1")
    nodes = zk.get_children(f"{keeper_path}/processing")
    assert len(nodes) == 0

    node.query(
        f"""
        CREATE TABLE {dst_table_name} ({format})
        ENGINE = MergeTree
        ORDER BY a;
    """
    )
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv_name} TO {dst_table_name} AS SELECT * FROM {table_name} WHERE NOT sleepEachRow(0.5);
        """
    )

    found = False
    for _ in range(20):
        nodes = zk.get_children(f"{keeper_path}/processing")
        if len(nodes) > 0:
            found = True
            break
        time.sleep(1)
    assert found

    time.sleep(10)

    nodes = zk.get_children(f"{keeper_path}/processing")
    assert len(nodes) == 0


@pytest.mark.parametrize("mode", ["unordered", "ordered"])
def test_persistent_processing_failed_commit_retries(started_cluster, mode):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = (
        f"max_persistent_processing_failed_commit_retries_{generate_random_string()}"
    )
    dst_table_name = f"{table_name}_dst"
    mv_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    format = "a Int32, b String"

    processing_threads = 16
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 60,
            "cleanup_interval_min_ms": 100,
            "cleanup_interval_max_ms": 500,
            "polling_max_timeout_ms": 1000,
            "polling_backoff_ms": 100,
            "processing_threads_num": processing_threads,
        },
    )
    i = [0]

    def insert():
        i[0] += 1
        file_name = f"file_{table_name}_{i[0]}.csv"
        s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
        node.query(
            f"INSERT INTO FUNCTION {s3_function} select number, randomString(100) FROM numbers(10)"
        )

    insert()

    zk = started_cluster.get_kazoo_client("zoo1")
    nodes = zk.get_children(f"{keeper_path}/processing")
    assert len(nodes) == 0
    is_ordered = mode == "ordered"
    if is_ordered:
        nodes = zk.get_children(f"{keeper_path}/buckets")
        assert len(nodes) == processing_threads
        for id in range(processing_threads):
            try:
                zk.get(f"{keeper_path}/buckets/{id}/lock")
                assert False
            except NoNodeError:
                pass

    node.query(
        f"""
        CREATE TABLE {dst_table_name} ({format})
        ENGINE = MergeTree
        ORDER BY a;
    """
    )

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_commit_once")
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv_name} TO {dst_table_name} AS SELECT * FROM {table_name} WHERE NOT sleepEachRow(0.5);
        """
    )

    found = False
    for _ in range(100):
        nodes = zk.get_children(f"{keeper_path}/processing")
        if len(nodes) > 0:
            found = True
            break
        time.sleep(0.1)
    assert found
    if is_ordered:
        locked_buckets = 0
        for id in range(processing_threads):
            try:
                zk.get(f"{keeper_path}/buckets/{id}/lock")
                locked_buckets += 1
            except NoNodeError:
                pass
        assert locked_buckets > 0

    found = False
    for _ in range(10):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Successfully committed"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_commit_once")

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Failed to commit processed files at try 1"
    )
    assert not node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Failed to commit processed files at try 5"
    )

    nodes = zk.get_children(f"{keeper_path}/processing")
    assert len(nodes) == 0

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_commit")
    insert()

    found = False
    for _ in range(20):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Failed to process data: Code: 999. Coordination::Exception: Failed to commit processed files"
        ):
            found = True
            break
        time.sleep(1)

    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_commit")
    assert found

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Failed to commit processed files at try 10"
    )

    found = False
    for _ in range(30):
        nodes = zk.get_children(f"{keeper_path}/processing")
        if len(nodes) == 0:
            found = True
            break
        time.sleep(1)
    nodes = zk.get_children(f"{keeper_path}/processing")
    assert found, f"Nodes: {nodes}"

    node.query(f"DROP TABLE default.{table_name} SYNC")
    if is_ordered:
        for id in range(processing_threads):
            try:
                zk.get(f"{keeper_path}/buckets/{id}/lock")
                assert False
            except NoNodeError:
                pass


def test_metadata_cache_exact_size_tracking(started_cluster):
    node = started_cluster.instances["instance"]
    mode = "unordered"
    # Clear the cache, there is no drop cache command for now
    node.restart_clickhouse()

    table_name = f"test_cache_exact_{mode}_{uuid.uuid4().hex[:8]}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "metadata_cache_size_bytes": 100000,
            "metadata_cache_size_elements": 100,
            "processing_threads_num": 1,
        },
    )

    # Process 1 file first to measure exact sizeof(FileStatus)
    generate_random_files(
        started_cluster, files_path, 1, start_ind=0, row_num=5
    )
    create_mv(node, table_name, dst_table_name)

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    for _ in range(60):
        if 5 == get_count():
            break
        time.sleep(1)

    assert 5 == get_count()

    cache_size_bytes_str = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeBytes'"
    ).strip()

    cache_size_elements_str = node.query(
        "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeElements'"
    ).strip()

    if not cache_size_bytes_str or not cache_size_elements_str:
        logging.warning("Cache metrics not available, skipping size verification")
        return

    cache_size_bytes = int(cache_size_bytes_str)
    cache_size_elements = int(cache_size_elements_str)

    assert cache_size_elements == 1, f"Expected 1 cache element, got {cache_size_elements}"

    # Measure exact sizeof(FileStatus) for this platform
    sizeof_file_status = cache_size_bytes
    logging.info(f"sizeof(FileStatus) = {sizeof_file_status} bytes")

    # Sanity check: FileStatus has 2 mutexes + 6 atomics + 1 string + additional cache tracking fields.
    # The weight also includes the capacity of the path string, which depends on the allocation
    # rounding of the standard library (libc++ from LLVM 23 rounds long strings to 16 bytes instead of 8).
    assert 200 <= sizeof_file_status <= 320, f"Unexpected sizeof(FileStatus) = {sizeof_file_status}"

    # Process 19 more files
    files_to_generate = 19
    generate_random_files(
        started_cluster, files_path, files_to_generate, start_ind=1, row_num=5
    )

    expected_rows = 100  # 20 files * 5 rows
    for _ in range(60):
        if expected_rows == get_count():
            break
        time.sleep(1)

    assert expected_rows == get_count(), f"Expected {expected_rows} rows, got {get_count()}"

    cache_size_bytes = int(
        node.query(
            "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeBytes'"
        ).strip()
    )
    cache_size_elements = int(
        node.query(
            "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeElements'"
        ).strip()
    )

    logging.info(
        f"Cache metrics: {cache_size_elements} elements, {cache_size_bytes} bytes"
    )

    assert cache_size_elements == 20, f"Expected 20 cache elements, got {cache_size_elements}"

    # Verify exact total size = sizeof(FileStatus) * number_of_files
    expected_total_size = sizeof_file_status * 20
    assert cache_size_bytes == expected_total_size, (
        f"Cache size {cache_size_bytes} doesn't match expected {expected_total_size} (sizeof(FileStatus) * 20)"
    )

    # Test that ALTER immediately evicts cache entries
    size_for_10_files = sizeof_file_status * 10
    node.query(
        f"""
        ALTER TABLE {table_name}
        MODIFY SETTING
            metadata_cache_size_bytes = {size_for_10_files},
            metadata_cache_size_elements = 10
        """
    )

    new_cache_size_bytes = int(
        node.query(
            "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeBytes'"
        ).strip()
    )
    new_cache_size_elements = int(
        node.query(
            "SELECT value FROM system.metrics WHERE metric = 'ObjectStorageQueueMetadataCacheSizeElements'"
        ).strip()
    )

    logging.info(
        f"After eviction - Cache metrics: {new_cache_size_elements} elements, {new_cache_size_bytes} bytes"
    )

    assert new_cache_size_elements <= 10, (
        f"Cache elements {new_cache_size_elements} should be evicted to <= 10"
    )
    assert new_cache_size_bytes <= size_for_10_files, (
        f"Cache size {new_cache_size_bytes} should be evicted to <= {size_for_10_files}"
    )


@pytest.mark.parametrize("mode", ["unordered"])
def test_deduplication(started_cluster, mode):
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_deduplication_{mode}_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    mv_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    format = "a Int32, b String"

    processing_threads = 16
    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        format=format,
        additional_settings={
            "keeper_path": keeper_path,
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 60,
            "cleanup_interval_min_ms": 100,
            "cleanup_interval_max_ms": 500,
            "polling_max_timeout_ms": 200,
            "polling_backoff_ms": 100,
            "processing_threads_num": processing_threads,
            # Set tracked files limit to 1, to make sure we try to read
            # those files again and deduplicate
            "s3queue_tracked_file_ttl_sec": 1,
            "after_processing": "delete",
            "deduplication_v2": 1,
        },
    )
    i = [0]

    num_rows = 5

    def insert(file_i=None):
        i[0] += 1
        if file_i is None:
            file_name = f"file_{table_name}_{i[0]}.csv"
        else:
            file_name = f"file_{table_name}_{file_i}.csv"

        s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
        node.query(
            f"INSERT INTO FUNCTION {s3_function} select number, toString({i[0]}) FROM numbers({num_rows})"
        )

    files_num = 10
    for _ in range(files_num):
        insert()

    node.query(
        f"""
        CREATE TABLE {dst_table_name} ({format}, _path String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table_name}', 'node')
        ORDER BY a SETTINGS replicated_deduplication_window_seconds_for_async_inserts = 1000;
    """
    )

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_insert")
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv_name} TO {dst_table_name} AS SELECT *, _path FROM {table_name};
        """
    )

    found = False
    for _ in range(50):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Failed to process data: Code: 710. DB::Exception: Failed after insert"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    expected_rows = files_num * num_rows
    assert expected_rows == int(node.query(f"SELECT count() FROM {dst_table_name}"))

    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_insert")

    found = False
    for _ in range(50):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Successfully committed 10 files"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Failed to process data:"
    )
    assert expected_rows == int(node.query(f"SELECT count() FROM {dst_table_name}"))

    node.query(
        f"""
        ALTER TABLE {table_name} MODIFY SETTING after_processing='keep'
    """
    )

    insert(1)

    found = False
    for _ in range(50):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Successfully committed 1 files"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    # etag changed, we should not deduplicate the file
    files_num += 1
    expected_rows = files_num * num_rows
    # We processed the file above, but it was deduplicated, so nothing in destination table.
    assert expected_rows == int(node.query(f"SELECT count() FROM {dst_table_name}"))

    # wait for node ttl to expire and we will process the file again,
    # but now that after_processing=keep, we will deduplicate it,
    # as etag did not change.
    found = False
    for _ in range(50):
        node.query("SYSTEM FLUSH LOGS")
        if 1 < int(
            node.query(
                f"SELECT count() FROM system.text_log WHERE message ilike '%Successfully committed 1 files%' and logger_name ilike '%{table_name}%'"
            )
        ):
            found = True
            break
        time.sleep(1)
    assert found

    assert files_num * num_rows == int(
        node.query(f"SELECT count() FROM {dst_table_name}")
    )


@pytest.mark.parametrize("mode", ["unordered"])
def test_deduplication_with_multiple_chunks(started_cluster, mode):
    """
    Test deduplication when files are processed in multiple chunks.
    Each chunk will have a deduplication token = etag + file offset.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_deduplication_chunks_{mode}_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    mv_name = f"{table_name}_mv"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    format = "a Int32, b String"

    processing_threads = 16
    num_rows = 500000
    files_num = 5

    create_table(
        started_cluster,
        node,
        table_name,
        mode,
        files_path,
        format=format,
        file_format="parquet",
        additional_settings={
            "keeper_path": keeper_path,
            "use_persistent_processing_nodes": 1,
            "persistent_processing_node_ttl_seconds": 60,
            "cleanup_interval_min_ms": 100,
            "cleanup_interval_max_ms": 200,
            "polling_max_timeout_ms": 200,
            "polling_backoff_ms": 100,
            "processing_threads_num": processing_threads,
            # Set tracked files limit to 1, to make sure we try to read
            # those files again and deduplicate
            "s3queue_tracked_file_ttl_sec": 1,
            "after_processing": "delete",
            "deduplication_v2": 1,
        },
    )
    i = [0]

    def insert(file_i=None):
        i[0] += 1
        if file_i is None:
            file_name = f"file_{table_name}_{i[0]}.parquet"
        else:
            file_name = f"file_{table_name}_{file_i}.parquet"

        s3_function = f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"
        node.query(
            f"INSERT INTO FUNCTION {s3_function} select number, randomString(100) FROM numbers({num_rows})"
        )

    for _ in range(files_num):
        insert()

    node.query(
        f"""
        CREATE TABLE {dst_table_name} ({format}, _path String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table_name}', 'node')
        ORDER BY a SETTINGS replicated_deduplication_window_seconds_for_async_inserts = 1000;
    """
    )

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_insert")
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {mv_name} TO {dst_table_name} AS SELECT *, _path FROM {table_name};
        """
    )

    # Wait for commit failures due to failpoint
    found = False
    for _ in range(100):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Failed to process data: Code: 710. DB::Exception: Failed after insert"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    # We must have successfully inserted all the data
    assert files_num * num_rows == int(
        node.query(f"SELECT count() FROM {dst_table_name}")
    )

    node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_insert")

    # Wait for successful commit after disabling failpoint
    found = False
    for _ in range(50):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Successfully committed {files_num} files"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    assert node.contains_in_log(
        f"StorageS3Queue (default.{table_name}): Failed to process data:"
    )

    assert files_num * num_rows == int(
        node.query(f"SELECT count() FROM {dst_table_name}")
    )

    for ii in range(files_num):
        file_name = f"{files_path}/file_{table_name}_{ii + 1}.parquet"
        step = 65409

        # We read at least 3 chunks per each file, each chunk will have size of 65409
        assert node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Read {step} rows from file {file_name} (file offset: 0"
        )
        assert node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Read {step} rows from file {file_name} (file offset: {step}"
        )
        assert node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Read {step} rows from file {file_name} (file offset: {step * 2}"
        )

    node.query(
        f"""
        ALTER TABLE {table_name} MODIFY SETTING after_processing='keep'
    """
    )

    insert(1)

    found = False
    for _ in range(50):
        if node.contains_in_log(
            f"StorageS3Queue (default.{table_name}): Successfully committed 1 files"
        ):
            found = True
            break
        time.sleep(1)
    assert found

    # We inserted 2 files with the same name, but etag is now different,
    # so it is treated as separate files.
    files_num += 1
    assert files_num * num_rows == int(
        node.query(f"SELECT count() FROM {dst_table_name}")
    )

    # wait for node ttl to expire and we will process the file again,
    # but now that after_processing=keep, we will deduplicate it,
    # as etag did not change.
    found = False
    for _ in range(50):
        node.query("SYSTEM FLUSH LOGS")
        if 1 < int(
            node.query(
                f"SELECT count() FROM system.text_log WHERE message ilike '%Successfully committed 1 files%' and logger_name ilike '%{table_name}%'"
            )
        ):
            found = True
            break
        time.sleep(1)
    assert found

    assert files_num * num_rows == int(
        node.query(f"SELECT count() FROM {dst_table_name}")
    )


def test_failed_commit_after_success(started_cluster):
    """
    Test "failed after operation": the ZK multi-op succeeds but the connection is lost
    before the client receives the confirmation. On retry the commit fails with `ZNONODE`
    (processing node already removed). Without the fix the server aborts on a `chassert`
    in `~ObjectStorageQueueIFileMetadata`. With the fix the `uncertain_commit` flag makes
    the destructor check ownership instead of asserting; the file stays processed in ZK
    and is skipped on the next background iteration.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_failed_commit_after_success_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
        },
    )
    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=2)

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_commit_after_success")
    try:
        create_mv(node, table_name, dst_table_name)

        # Wait for the failpoint to trigger; commit fails but server must survive.
        commit_failed = False
        for _ in range(100):
            if node.contains_in_log(
                f"StorageS3Queue (default.{table_name}): Failed to process data"
            ):
                commit_failed = True
                break
            time.sleep(1)

        assert commit_failed, "Failpoint was not triggered"

        # Server must still be alive (no fatal assertion).
        assert node.query("SELECT 1").strip() == "1"

        # Data was inserted before the commit failed.
        assert 2 == int(node.query(f"SELECT count() FROM {dst_table_name}"))

        # Add a second file and wait for it to be processed — this confirms a new background
        # iteration ran. The total must be 4, not 6, meaning the first file was not re-processed.
        generate_random_files(started_cluster, files_path, 1, start_ind=1, row_num=2)
        for _ in range(100):
            if 4 == int(node.query(f"SELECT count() FROM {dst_table_name}")):
                break
            time.sleep(1)
        assert 4 == int(node.query(f"SELECT count() FROM {dst_table_name}")), (
            "File was re-processed (duplicate rows inserted)"
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_commit_after_success")


def test_failed_commit_after_success_select(started_cluster):
    """
    Same "failed after operation" scenario but via the SELECT path
    (`ObjectStorageQueueSource::commit`, triggered when `commit_on_select=1`).
    Verifies no `chassert` fires and the file is not re-processed.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_failed_commit_after_success_select_{generate_random_string()}"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        additional_settings={
            "keeper_path": keeper_path,
            "commit_on_select": 1,
            # Disable hash-ring batching so the FileIterator does not hold an extra
            # reference to the file metadata.  Without this, the metadata destructor
            # runs after the error response is already sent to the client (the
            # QueryPlan step keeps FileIterator alive until after the response), so
            # the chassert fires silently and the test cannot detect it.
            "enable_hash_ring_filtering": 0,
        },
    )
    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=2)

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_commit_after_success")
    try:
        # SELECT triggers ObjectStorageQueueSource::commit; the failpoint fires after the
        # successful tryMulti, simulating connection loss before the response arrives.
        # The exception from commit() may or may not reach the client depending on pipeline
        # buffering — do not assert on that.  Instead, detect the failure via the server log.
        try:
            node.query(f"SELECT * FROM {table_name}")
        except Exception:
            pass

        # Wait for the failpoint to trigger (commit failure is logged at ERROR level).
        commit_failed = False
        for _ in range(30):
            if node.contains_in_log(
                f"StorageS3Queue (default.{table_name}): Failed to commit data"
            ):
                commit_failed = True
                break
            time.sleep(1)

        assert commit_failed, "Failpoint was not triggered"

        # Server must still be alive (no fatal assertion in debug build).
        assert node.query("SELECT 1").strip() == "1"

        # The file is processed in ZK; a second SELECT must return 0 rows (not re-process).
        assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_commit_after_success")


@pytest.mark.parametrize("with_buckets", [False, True])
def test_ordered_retries_failed_file_before_newer_files(started_cluster, with_buckets):
    """
    In ordered mode a file whose insert failed must be retried before a newer file is
    committed. Otherwise the newer file moves the processed pointer past the failed file,
    and it is never read again, although it has retries left.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_ordered_retry_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_num = 4

    # The first file has the value which the constraint of the destination table rejects.
    values = [1000 if i == 1 else i for i in range(1, files_num + 1)]
    for i, value in enumerate(values, start=1):
        put_s3_file_content(
            started_cluster, f"{files_path}/host_{i}.csv", f"{value}\n".encode()
        )

    settings = {
        "keeper_path": keeper_path,
        "s3queue_loading_retries": 100000,
        # One file per batch, so the newer files are listed, but not read,
        # when the insert of the first file fails.
        "max_processed_files_before_commit": 1,
        "polling_min_timeout_ms": 100,
        "polling_max_timeout_ms": 100,
        "polling_backoff_ms": 0,
        "processing_threads_num": 1,
    }
    partitioning = {}
    if with_buckets:
        # All files have the same partition key, so they share one bucket
        # and one processed pointer.
        settings["processing_threads_num"] = 2
        settings["buckets"] = 2
        settings["bucketing_mode"] = "partition"
        partitioning = {
            "partitioning_mode": "regex",
            "partition_regex": "^(?P<host>[a-z]+)_[0-9]+[.]csv$",
            "partition_component": "host",
        }

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        format="column1 UInt32",
        additional_settings=settings,
        **partitioning,
    )

    node.query(
        f"""
        CREATE TABLE {dst_table_name}
        (column1 UInt32, _path String, CONSTRAINT no_thousand CHECK column1 != 1000)
        ENGINE = MergeTree ORDER BY column1
        """
    )
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {table_name}_mv TO {dst_table_name} AS
        SELECT column1, _path FROM {table_name}
        """
    )

    def get_retriable_nodes():
        try:
            nodes = zk.get_children(f"{keeper_path}/failed")
        except NoNodeError:
            return []
        return [name for name in nodes if name.endswith(".retriable")]

    def get_values():
        return [
            int(value)
            for value in node.query(
                f"SELECT column1 FROM {dst_table_name} ORDER BY column1"
            ).split()
        ]

    # The first file failed and was tried again: its retries count is at least 1.
    zk = started_cluster.get_kazoo_client("zoo1")
    failed_file = None
    for _ in range(100):
        retriable_nodes = get_retriable_nodes()
        if len(retriable_nodes) == 1:
            data, _ = zk.get(f"{keeper_path}/failed/{retriable_nodes[0]}")
            failed_file = json.loads(data)
            if int(failed_file["retries"]) >= 1:
                break
        time.sleep(0.5)

    assert failed_file is not None, "The insert of the first file did not fail"
    assert failed_file["file_path"].endswith("host_1.csv"), failed_file
    assert int(failed_file["retries"]) >= 1, failed_file

    # No newer file was committed while the first file waits for its retry.
    assert len(get_retriable_nodes()) == 1
    assert [] == get_values()

    node.query(f"ALTER TABLE {dst_table_name} DROP CONSTRAINT no_thousand")

    for _ in range(100):
        if len(get_values()) >= files_num:
            break
        time.sleep(0.5)

    # Every file is loaded exactly once, the failed one included.
    assert sorted(values) == get_values()

    node.query(f"DROP TABLE {table_name}_mv SYNC")
    node.query(f"DROP TABLE {table_name} SYNC")
    node.query(f"DROP TABLE {dst_table_name} SYNC")


@pytest.mark.parametrize("loading_retries", [0, 3])
def test_ordered_file_which_cannot_be_opened(started_cluster, loading_retries):
    """
    A file which cannot be opened (no row is read from it) must be counted as failed,
    the same as a file with a read error. Otherwise nothing ends its retries:
    it is either skipped without a record or taken again forever, blocking newer files.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_ordered_open_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"

    # The first file is not a gzip file, so its header cannot be read.
    put_s3_file_content(started_cluster, f"{files_path}/a.json.gz", b"not gzip")
    put_s3_file_content(
        started_cluster,
        f"{files_path}/b.json.gz",
        gzip.compress(b'{"value": 2}\n'),
    )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        format="value UInt64",
        file_format="JSONEachRow",
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": loading_retries,
            "max_processed_files_before_commit": 1,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "polling_backoff_ms": 0,
            "processing_threads_num": 1,
            # With parallel parsing the header is read when the reader is created.
            "input_format_parallel_parsing": 1,
        },
    )

    node.query(
        f"CREATE TABLE {dst_table_name} (value UInt64) ENGINE = MergeTree ORDER BY value"
    )
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {table_name}_mv TO {dst_table_name} AS
        SELECT value FROM {table_name}
        """
    )

    def get_values():
        return [
            int(value)
            for value in node.query(
                f"SELECT value FROM {dst_table_name} ORDER BY value"
            ).split()
        ]

    # The second file is loaded after the first one is given up.
    for _ in range(100):
        if get_values():
            break
        time.sleep(0.5)
    assert [2] == get_values()

    # The first file failed while it was opened, not while it was read.
    assert node.contains_in_log(
        f"Got an error while opening file {files_path}/a.json.gz"
    )

    # The first file is failed for good, after all its retries.
    zk = started_cluster.get_kazoo_client("zoo1")
    failed_nodes = zk.get_children(f"{keeper_path}/failed")
    assert len(failed_nodes) == 1, failed_nodes
    assert not failed_nodes[0].endswith(".retriable"), failed_nodes
    data, _ = zk.get(f"{keeper_path}/failed/{failed_nodes[0]}")
    failed_file = json.loads(data)
    assert failed_file["file_path"].endswith("a.json.gz"), failed_file
    assert int(failed_file["retries"]) == loading_retries, failed_file

    node.query(f"DROP TABLE {table_name}_mv SYNC")
    node.query(f"DROP TABLE {table_name} SYNC")
    node.query(f"DROP TABLE {dst_table_name} SYNC")


@pytest.mark.parametrize("error_on_open", [True, False])
@pytest.mark.parametrize(
    "processing_threads, parallel_inserts", [(1, 0), (4, 0), (4, 1)]
)
def test_unordered_files_which_cannot_be_loaded_respect_batch_limit(
    started_cluster, processing_threads, parallel_inserts, error_on_open
):
    """
    A file which cannot be opened, or cannot be read from its first row, takes a place
    in the batch, the same as a file which is processed: no commit has more files than
    `max_processed_files_before_commit`.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    table_name = f"test_unordered_bad_{generate_random_string()}"
    dst_table_name = f"{table_name}_dst"
    keeper_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    files_num = 20
    max_files = 5

    # Every fourth file is good. The others are either not gzip files, so their
    # headers cannot be read, or gzip files with a value which cannot be parsed.
    good_values = []
    for i in range(files_num):
        if i % 4 == 1:
            content = gzip.compress(f'{{"value": {i}}}\n'.encode())
            good_values.append(i)
        elif error_on_open:
            content = b"not gzip"
        else:
            content = gzip.compress(b'{"value": "not a number"}\n')
        put_s3_file_content(
            started_cluster, f"{files_path}/file_{i:02}.json.gz", content
        )
    bad_files_num = files_num - len(good_values)

    create_table(
        started_cluster,
        node,
        table_name,
        "unordered",
        files_path,
        format="value UInt64",
        file_format="JSONEachRow",
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_loading_retries": 0,
            "max_processed_files_before_commit": max_files,
            "polling_min_timeout_ms": 100,
            "polling_max_timeout_ms": 100,
            "polling_backoff_ms": 0,
            "processing_threads_num": processing_threads,
            "parallel_inserts": parallel_inserts,
            # With parallel parsing the header is read when the reader is created.
            "input_format_parallel_parsing": 1,
            "max_parsing_threads": 16,
        },
    )

    node.query(
        f"CREATE TABLE {dst_table_name} (value UInt64) ENGINE = MergeTree ORDER BY value"
    )
    node.query(
        f"""
        CREATE MATERIALIZED VIEW {table_name}_mv TO {dst_table_name} AS
        SELECT value FROM {table_name}
        """
    )

    zk = started_cluster.get_kazoo_client("zoo1")

    def get_failed_nodes():
        try:
            return zk.get_children(f"{keeper_path}/failed")
        except NoNodeError:
            return []

    def get_values():
        return [
            int(value)
            for value in node.query(
                f"SELECT value FROM {dst_table_name} ORDER BY value"
            ).split()
        ]

    for _ in range(100):
        if len(get_failed_nodes()) == bad_files_num and get_values() == good_values:
            break
        time.sleep(0.5)
    assert len(get_failed_nodes()) == bad_files_num
    assert get_values() == good_values

    # The files failed at the expected place. A file which waits for a place
    # in the batch is opened again, so it can have several lines.
    open_errors = int(
        node.count_in_log(f"Got an error while opening file {files_path}/")
    )
    read_errors = int(
        node.count_in_log(f"Will set file {files_path}/.* as failed (processed rows: 0)")
    )
    if error_on_open:
        assert open_errors >= bad_files_num
        assert read_errors == 0
    else:
        assert open_errors == 0
        assert read_errors == bad_files_num

    node.query("SYSTEM FLUSH LOGS s3queue_log")
    batch_sizes = [
        int(size)
        for size in node.query(
            f"""
            SELECT count() FROM system.s3queue_log
            WHERE table = '{table_name}'
            GROUP BY commit_id
            """
        ).split()
    ]
    assert sum(batch_sizes) == files_num, batch_sizes
    assert max(batch_sizes) <= max_files, batch_sizes

    node.query(f"DROP TABLE {table_name}_mv SYNC")
    node.query(f"DROP TABLE {table_name} SYNC")
    node.query(f"DROP TABLE {dst_table_name} SYNC")
