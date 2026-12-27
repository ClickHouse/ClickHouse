import gzip
import json
import logging
import threading
import time
import uuid
from datetime import datetime

import pytest
from kazoo.exceptions import NoNodeError

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    generate_random_files,
    put_s3_file_content,
    create_table,
    create_mv,
    generate_random_string,
    count_minio_objects,
)
from helpers.config_cluster import minio_secret_key
from helpers.test_tools import assert_eq_with_retry

AVAILABLE_MODES = ["unordered", "ordered", "exclusive"]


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
        },
    )
    values = []
    num_rows = 1000000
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
                f"SELECT count() FROM system.s3queue_log WHERE table = '{table_name}' and status = 'Failed' and exception ilike '%Failed to read file. Processed rows%'"
            )
        )
    finally:
        node.query(
            "SYSTEM DISABLE FAILPOINT object_storage_queue_fail_in_the_middle_of_file"
        )

    def get_count():
        return int(node.query(f"SELECT count() FROM {dst_table_name}"))

    assert 0 == get_count()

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


def test_concurrent_committing_selects_on_ordered_queue(started_cluster):
    """
    Committing SELECT queries on one unbucketed ordered queue have their own file
    iterators and commit the single processed pointer on their own. A query that
    takes a later file and commits it while an earlier file is still being read
    by another query moves the pointer past that file, so the slower query fails
    to commit (the file is already below the pointer) and its rows are lost for
    the queue.

    The first SELECT is parked by `object_storage_queue_sleep_in_generate` while
    it reads the first file. The second SELECT starts meanwhile. Committing
    SELECTs have to run one at a time: both must succeed and every row must be
    returned exactly once.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_concurrent_select_ordered_{generate_random_string()}"
    files_path = f"{table_name}_data"
    big_rows = 500000
    small_rows = 10

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )

    def s3_function(file_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"

    node.query(f"INSERT INTO FUNCTION {s3_function('a.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({big_rows})")
    node.query(f"INSERT INTO FUNCTION {s3_function('b.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({small_rows})")

    select = f"SELECT count() FROM {table_name}"
    results = {}

    def run_select(name):
        results[name] = node.query_and_get_answer_with_error(select)

    first = threading.Thread(target=run_select, args=("first",))
    second = threading.Thread(target=run_select, args=("second",))

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        first.start()
        deadline = time.time() + 30
        while time.time() < deadline:
            if int(
                node.query(
                    f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%' AND file_name ilike '%a.csv' AND status = 'Processing' AND rows_processed > 0"
                )
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the first SELECT did not start reading a.csv")

        second.start()
        first.join(timeout=120)
        second.join(timeout=120)
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")

    for name in ("first", "second"):
        answer, error = results[name]
        assert not error, f"{name} SELECT failed: {error}"

    # The first SELECT lists both files, so it takes both. The second one waits for it and finds nothing left.
    assert int(results["first"][0]) + int(results["second"][0]) == big_rows + small_rows
    assert 0 == int(node.query(select))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_selects_on_two_ordered_queues_in_opposite_orders(started_cluster):
    """
    A committing SELECT reading two unbucketed ordered queues locks both of them.
    Queries reading them in opposite orders must not deadlock: one of them could
    otherwise hold the first queue while waiting for the second one, held by
    another query which waits for the first one.

    The first queue is held by a SELECT parked by `object_storage_queue_sleep_in_generate`,
    so the queries reading both queues start while it is busy. All of them must
    succeed and every row must be returned exactly once.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    first, second = [f"test_opposite_orders_{i}_{suffix}" for i in range(2)]
    big_rows = 500000
    small_rows = 10

    for table_name in (first, second):
        create_table(
            started_cluster,
            node,
            table_name,
            "ordered",
            f"{table_name}_data",
            additional_settings={
                "s3queue_processing_threads_num": 1,
                "commit_on_select": 1,
                "enable_hash_ring_filtering": 0,
            },
        )

    def s3_function(table_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{table_name}_data/a.csv', 'minio', '{minio_secret_key}')"

    node.query(f"INSERT INTO FUNCTION {s3_function(first)} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({big_rows})")
    node.query(f"INSERT INTO FUNCTION {s3_function(second)} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({small_rows})")

    queries = [f"SELECT count() FROM {first}"] + [f"SELECT count() FROM (SELECT * FROM {a} UNION ALL SELECT * FROM {b})" for a, b in [(first, second), (second, first)] * 3]
    results = [None] * len(queries)

    def run_select(i):
        results[i] = node.query_and_get_answer_with_error(queries[i], query_id=f"{suffix}_{i}")

    threads = [threading.Thread(target=run_select, args=(i,)) for i in range(len(queries))]

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        threads[0].start()
        deadline = time.time() + 30
        while time.time() < deadline:
            if int(
                node.query(f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{first}%' AND file_name ilike '%a.csv' AND status = 'Processing' AND rows_processed > 0")
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the first SELECT did not start reading a.csv")

        for thread in threads[1:]:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")

    stuck = [queries[i] for i, thread in enumerate(threads) if thread.is_alive()]
    if stuck:
        node.query(f"KILL QUERY WHERE query_id LIKE '{suffix}_%'")
    assert not stuck, f"queries did not finish: {stuck}"

    for query, (answer, error) in zip(queries, results):
        assert not error, f"{query} failed: {error}"
    assert sum(int(answer) for answer, _ in results) == big_rows + small_rows

    for table_name in (first, second):
        assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))
        node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_reading_ordered_queue_twice(started_cluster):
    """
    Two reads of one unbucketed ordered queue in one committing query would take
    files and move the processed pointer on their own, so the query is rejected
    before it reads anything.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_read_twice_ordered_{generate_random_string()}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )
    generate_random_files(started_cluster, files_path, 2, start_ind=0, row_num=10)

    error = node.query_and_get_error(f"SELECT count() FROM {table_name} UNION ALL SELECT count() FROM {table_name}")
    assert "QUERY_NOT_ALLOWED" in error and "more than once" in error, error

    assert 20 == int(node.query(f"SELECT count() FROM {table_name}"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_selects_on_two_tables_with_one_keeper_path(started_cluster):
    """
    Two tables with one keeper path share the processed pointer of one queue.
    A committing query reading both is rejected before it reads anything, and
    committing SELECTs through the two tables run one at a time: both must
    succeed and every row must be returned exactly once.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    first, second = [f"test_one_keeper_path_{i}_{suffix}" for i in range(2)]
    files_path = f"{first}_data"
    big_rows = 500000
    small_rows = 10

    for table_name in (first, second):
        create_table(
            started_cluster,
            node,
            table_name,
            "ordered",
            files_path,
            additional_settings={
                "keeper_path": f"/clickhouse/test_{first}",
                "s3queue_processing_threads_num": 1,
                "commit_on_select": 1,
                "enable_hash_ring_filtering": 0,
            },
        )

    def s3_function(file_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"

    node.query(f"INSERT INTO FUNCTION {s3_function('a.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({big_rows})")
    node.query(f"INSERT INTO FUNCTION {s3_function('b.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({small_rows})")

    error = node.query_and_get_error(f"SELECT count() FROM {first} UNION ALL SELECT count() FROM {second}")
    assert "QUERY_NOT_ALLOWED" in error and "more than once" in error, error

    results = {}

    def run_select(table_name):
        results[table_name] = node.query_and_get_answer_with_error(f"SELECT count() FROM {table_name}")

    threads = {table_name: threading.Thread(target=run_select, args=(table_name,)) for table_name in (first, second)}

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        threads[first].start()
        deadline = time.time() + 30
        while time.time() < deadline:
            if int(
                node.query(f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{first}%' AND file_name ilike '%a.csv' AND status = 'Processing' AND rows_processed > 0")
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the first SELECT did not start reading a.csv")

        threads[second].start()
        for thread in threads.values():
            thread.join(timeout=120)
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")

    for table_name in (first, second):
        answer, error = results[table_name]
        assert not error, f"SELECT from {table_name} failed: {error}"

    # The first SELECT lists both files, so it takes both. The second one waits for it and finds nothing left.
    assert int(results[first][0]) + int(results[second][0]) == big_rows + small_rows
    for table_name in (first, second):
        assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    for table_name in (first, second):
        node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_with_global_in_over_ordered_queue(started_cluster):
    """
    The initiator plans a `GLOBAL IN` subquery over a `remote` table more than
    once (also to collect filters for analysis), but reads it once, so a
    committing read of an unbucketed ordered queue there is allowed. A query
    that really reads the queue twice is still rejected before it reads anything.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_global_in_ordered_{generate_random_string()}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            # Squashing the `GLOBAL IN` rows cannot handle the deduplication info `deduplication_v2` attaches.
            "deduplication_v2": 0,
        },
    )
    generate_random_files(started_cluster, files_path, 2, start_ind=0, row_num=10)

    error = node.query_and_get_error(f"SELECT count() FROM {table_name} WHERE column1 GLOBAL IN (SELECT column1 FROM {table_name})")
    assert "QUERY_NOT_ALLOWED" in error and "more than once" in error, error

    assert 20 == int(node.query(f"SELECT number FROM remote('127.0.0.1', numbers(100)) WHERE number GLOBAL IN (SELECT count() FROM {table_name})"))
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_lock_released_after_failure(started_cluster):
    """
    A committing SELECT which fails right after locking an unbucketed ordered
    queue must release the lock, so that a SELECT with another query id does
    not wait for it forever.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_select_lock_failure_{generate_random_string()}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )
    generate_random_files(started_cluster, files_path, 1, start_ind=0, row_num=10)

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_fail_after_committing_select_lock")
    try:
        error = node.query_and_get_error(f"SELECT count() FROM {table_name}")
        assert "FAULT_INJECTED" in error, error
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_fail_after_committing_select_lock")

    assert 10 == int(node.query(f"SELECT count() FROM {table_name}", timeout=60))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_reading_ordered_queue_locally_and_remotely(started_cluster):
    """
    A loopback `remote` read is a secondary query with its own query id. If it
    took the queue lock on its own, it would wait for the queue held by the
    local read of its initial query, which cannot finish before it. It shares
    the locks of its initial query instead. The local reader holds the locks of
    its queue until it commits and releases them early, so the loopback branch
    waits for that release and then reads what is left (nothing, while the
    local branch claimed every file). It must not fail either: the local read
    may have committed files by the time it starts. Every row is returned
    exactly once.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_read_locally_and_remotely_{generate_random_string()}"
    files_path = f"{table_name}_data"

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )

    remote = f"remote('127.0.0.1', 'default', '{table_name}')"
    generate_random_files(started_cluster, files_path, 3, start_ind=0, row_num=10)
    assert 30 == int(
        node.query(
            f"SELECT count() FROM (SELECT * FROM {table_name} UNION ALL SELECT * FROM {remote}) SETTINGS prefer_localhost_replica = 0, max_execution_time = 60",
            timeout=120,
        )
    )
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    # A query reading the queue only through `remote` takes the lock as usual.
    generate_random_files(started_cluster, files_path, 2, start_ind=3, row_num=10)
    assert 20 == int(
        node.query(
            f"SELECT count() FROM {remote} SETTINGS prefer_localhost_replica = 0",
            timeout=60,
        )
    )
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_on_ordered_queue_with_one_bucket(started_cluster):
    """
    With `buckets = 1` an ordered queue has a single processed pointer, also
    with several processing threads. Each source of a committing SELECT commits
    on its own, so a source done with small later files could move the pointer
    past a big earlier file another source is still reading, which then fails
    to commit. A committing SELECT reads such a queue with one source.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_one_bucket_select_{generate_random_string()}"
    files_path = f"{table_name}_data"
    big_rows = 500000
    small_rows = 10

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_buckets": 1,
            "s3queue_processing_threads_num": 4,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )

    def s3_function(file_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"

    node.query(f"INSERT INTO FUNCTION {s3_function('a.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({big_rows})")
    for file_name in ("b.csv", "c.csv", "d.csv"):
        node.query(f"INSERT INTO FUNCTION {s3_function(file_name)} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({small_rows})")

    assert big_rows + 3 * small_rows == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_waiting_with_break_on_timeout(started_cluster):
    """
    With `timeout_overflow_mode = 'break'` a timeout does not cancel the query, so
    a committing SELECT waiting for another one on an unbucketed ordered queue
    stops waiting on its own: it reads nothing and leaves the files for a later read.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_select_wait_break_{generate_random_string()}"
    files_path = f"{table_name}_data"
    big_rows = 500000
    small_rows = 10

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )

    def s3_function(file_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"

    def insert(file_name, rows):
        node.query(f"INSERT INTO FUNCTION {s3_function(file_name)} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({rows})")

    insert("a.csv", big_rows)
    insert("b.csv", small_rows)

    results = {}

    def run_first():
        results["first"] = node.query_and_get_answer_with_error(f"SELECT count() FROM {table_name}")

    first = threading.Thread(target=run_first)

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        first.start()
        deadline = time.time() + 30
        while time.time() < deadline:
            if int(
                node.query(
                    f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%' AND file_name ilike '%a.csv' AND status = 'Processing' AND rows_processed > 0"
                )
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the first SELECT did not start reading a.csv")

        # Not listed by the first SELECT, which is parked in a.csv.
        insert("c.csv", small_rows)
        answer = node.query(
            f"SELECT * FROM {table_name} SETTINGS max_execution_time = 1, timeout_overflow_mode = 'break'",
            timeout=60,
        )
        # Give the first SELECT a moment to commit a.csv: it does that before it releases the queue,
        # so this tells that the second one did not wait.
        time.sleep(1)
        status_when_returned = node.query(f"SELECT status FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%' AND file_name ilike '%a.csv'").strip()
        first.join(timeout=120)
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")

    assert answer == "", answer
    assert status_when_returned == "Processing", status_when_returned
    answer, error = results["first"]
    assert not error, f"first SELECT failed: {error}"
    assert big_rows + small_rows == int(answer)
    assert small_rows == int(node.query(f"SELECT count() FROM {table_name}"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_background_yields(started_cluster):
    """
    Two tables share one ordered keeper path (one processed pointer): `bg`
    has a materialized view attached (its background batch's rows are
    persisted to the view, so a background reader exists); `sel` has no
    views and commit_on_select=1, so its SELECT is the committing one.
    Tables sharing a keeper path must agree on after_processing, so both
    move their processed files (each to its own move prefix).
    The background of `bg` takes a.csv and is parked mid-file by a failpoint
    (enabled before a.csv is uploaded; it fires once, on the first reader),
    and its commit is additionally bounded by
    s3queue_max_processing_time_sec_before_commit, so it lands after the
    SELECT has committed c.csv: the processed pointer is strictly past a.csv.
    The SELECT claims c.csv (a.csv is already Processing) and commits it while
    holding the queue, so the background's commit of a.csv is held back until
    the release, then finds the pointer past a.csv. The overtaken file's rows
    are durable in the view, so it ends Processed (not Failed) without moving
    the pointer, its source object is still moved (the after_processing action
    must run even though the commit needed no Keeper update), and the
    streaming task stays alive (a new file is processed afterwards).
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    bg, sel = [f"test_bg_yield_{i}_{suffix}" for i in range(2)]
    keeper_path = f"/clickhouse/test_{bg}"
    files_path = f"{bg}_data"
    small_rows = 2000000
    big_rows = 10
    bg_moved, sel_moved = f"{bg}_moved", f"{sel}_moved"

    create_table(
        started_cluster,
        node,
        bg,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=bg_moved,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "enable_hash_ring_filtering": 0,
            "s3queue_polling_max_timeout_ms": 50,
            "s3queue_max_processing_time_sec_before_commit": 8,
        },
    )
    create_mv(node, bg, f"{bg}_dst")
    create_table(
        started_cluster,
        node,
        sel,
        "ordered",
        files_path,
        after_processing="move",
        move_to_prefix=sel_moved,
        additional_settings={
            "keeper_path": keeper_path,
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
        },
    )

    def s3_function(file_name):
        return f"s3('http://{started_cluster.minio_host}:{started_cluster.minio_port}/{started_cluster.minio_bucket}/{files_path}/{file_name}', 'minio', '{minio_secret_key}')"

    def cache_status(file_name):
        return node.query(f"SELECT status FROM system.s3queue_metadata_cache WHERE zookeeper_path = '{keeper_path}' AND file_name ilike '%{file_name}'").strip()

    # Enable the failpoint before a.csv exists, so the first reader of any file parks mid-pull
    # (it sleeps once after the first block); the background of `bg` is that reader.
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        node.query(f"INSERT INTO FUNCTION {s3_function('a.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({small_rows})")

        results = {}

        def run_select():
            results["select"] = node.query_and_get_answer_with_error(f"SELECT count() FROM {sel}", timeout=300)

        select_thread = threading.Thread(target=run_select)

        # Park the background in a.csv before any SELECT starts, so the Processing state
        # observed here is the background's claim; the SELECT cannot start before this.
        deadline = time.time() + 120
        while time.time() < deadline:
            if int(
                node.query(f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path = '{keeper_path}' AND file_name ilike '%a.csv' AND status = 'Processing' AND rows_processed > 0")
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the background did not start reading a.csv")

        # The background is parked and its batch holds a.csv alone: upload c.csv now, so the
        # SELECT (started below) is the only one that can claim it.
        node.query(f"INSERT INTO FUNCTION {s3_function('c.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers({big_rows})")
        select_thread.start()
        select_thread.join(timeout=600)
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")

    answer, error = results["select"]
    assert not error, f"the committing SELECT failed: {error}"
    # a.csv is claimed by the parked background, so the SELECT reads only c.csv.
    assert big_rows == int(answer), answer

    # The background's commit of a.csv lands after the SELECT moved the pointer past it
    # (held back by the queue lock, then bounded by the processing-time limit). The rows are
    # durable in the view, so the overtaken file ends Processed, not Failed.
    deadline = time.time() + 60
    while time.time() < deadline:
        if cache_status("a.csv") == "Processed":
            break
        time.sleep(0.1)
    assert cache_status("a.csv") == "Processed", cache_status("a.csv")

    # The view received the rows the background read before the commit (a prefix of a.csv,
    # possibly all of it), exactly once.
    a_in_view = int(node.query(f"SELECT count() FROM {bg}_dst WHERE _path ilike '%a.csv'"))
    assert 0 < a_in_view <= small_rows, a_in_view
    assert int(node.query(f"SELECT uniqExact(column1) FROM {bg}_dst WHERE _path ilike '%a.csv'")) == a_in_view

    # The commit needed no Keeper update (the pointer is past a.csv), but the after_processing
    # action must still run: a.csv is moved to `bg`'s prefix and c.csv (committed by the
    # SELECT) to `sel`'s prefix, so the source path ends up empty.
    def minio_counts():
        return (
            count_minio_objects(started_cluster, started_cluster.minio_bucket, files_path),
            count_minio_objects(started_cluster, started_cluster.minio_bucket, bg_moved),
            count_minio_objects(started_cluster, started_cluster.minio_bucket, sel_moved),
        )

    source_count, bg_moved_count, sel_moved_count = minio_counts()
    deadline = time.time() + 60
    while not (source_count == 0 and bg_moved_count >= 1 and sel_moved_count >= 1) and time.time() < deadline:
        time.sleep(0.1)
        source_count, bg_moved_count, sel_moved_count = minio_counts()
    assert source_count == 0, minio_counts()
    assert bg_moved_count >= 1 and sel_moved_count >= 1, minio_counts()

    # The streaming task is alive despite the overtaken file: it takes a new file and processes it
    # fully (d.csv is tiny, so it is read to the end and committed normally, then moved).
    node.query(f"INSERT INTO FUNCTION {s3_function('d.csv')} SELECT number AS column1, number AS column2, number AS column3 FROM numbers(10)")
    deadline = time.time() + 60
    while time.time() < deadline:
        if cache_status("d.csv") == "Processed":
            break
        time.sleep(0.1)
    assert cache_status("d.csv") == "Processed", cache_status("d.csv")
    assert cache_status("a.csv") == "Processed", cache_status("a.csv")
    assert int(node.query(f"SELECT count() FROM {bg}_dst WHERE _path ilike '%d.csv'")) == 10
    source_count, bg_moved_count, sel_moved_count = minio_counts()
    deadline = time.time() + 30
    while not (source_count == 0 and bg_moved_count == 2 and sel_moved_count == 1) and time.time() < deadline:
        time.sleep(0.1)
        source_count, bg_moved_count, sel_moved_count = minio_counts()
    assert source_count == 0, minio_counts()
    assert bg_moved_count == 2 and sel_moved_count == 1, minio_counts()

    # The committing SELECT returned the rows exactly once (asserted above); committed rows then
    # leave the committing table, and the background's rows went to the view only, so neither
    # table holds them afterwards.
    assert 0 == int(node.query(f"SELECT count() FROM {sel}"))
    assert 0 == int(node.query(f"SELECT count() FROM {bg}"))

    node.query(f"DROP TABLE {bg} SYNC")
    node.query(f"DROP TABLE {sel} SYNC")
    node.query(f"DROP TABLE {bg}_dst")


def test_committing_select_loopback_remote_same_queue(started_cluster):
    """
    A committing SELECT over an unbucketed ordered queue, read both locally and through a
    loopback `remote` (its secondary query). The loopback branch shares the initial query's
    lock group and commit: the branches' claims serialize file access, so every file is
    read exactly once and the query consumes the whole queue in a single commit.
    The queue is created with polling parked for an hour, so the background lists and
    consumes nothing while the test runs and the test is fully deterministic: the query's
    answer is the sum of all the files (a file read by both branches would double it), the
    queue ends up empty and every file is Processed.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_loopback_remote_{generate_random_string()}"
    files_path = f"{table_name}_data"
    row_num = 10

    def put_file(i):
        values = "\n".join(f"{i * row_num + r},{i * row_num + r},{i * row_num + r}" for r in range(row_num)) + "\n"
        put_s3_file_content(started_cluster, f"{files_path}/test_{i}.csv", values.encode())

    for i in range(4):
        put_file(i)

    # Park the polling from creation: the background's first pass parks for the whole timeout
    # and never lists the files. (An MV-attached queue would reject a committing SELECT by an
    # engine check, so no view is attached.)
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            "s3queue_polling_min_timeout_ms": 3600000,
            "s3queue_polling_max_timeout_ms": 3600000,
            "s3queue_polling_backoff_ms": 3600000,
        },
    )

    remote = f"remote('127.0.0.1', 'default', '{table_name}')"
    # Every file has 10 rows, so the whole queue is 40 rows; a file read by both branches
    # would double the answer.
    answer = node.query(
        f"SELECT count() FROM (SELECT * FROM {table_name} UNION ALL SELECT * FROM {remote}) SETTINGS prefer_localhost_replica = 0, max_execution_time = 60",
        timeout=120,
    )
    assert 40 == int(answer), answer
    # The queue is fully consumed: a second (committing) select over it reads nothing.
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))
    # Every file is Processed and none is left pending.
    assert 4 == int(node.query(f"SELECT countIf(status = 'Processed') FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%'"))
    assert 0 == int(node.query(f"SELECT countIf(status != 'Processed') FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%'"))

    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_remote_reads_ordered_queue_twice(started_cluster):
    """
    A remote query whose body reads one unbucketed ordered queue twice (a view that scans it in two
    branches). Both branches are one server-side query scanning the same queue twice: the scans share
    one pipeline, which may gate one of them on the other's completion (a hash join pulls the build
    side to completion first; with max_threads = 1 the waiting scan can occupy the only worker), so
    no schedule of the two scans is deadlock-free and the query is rejected at pipeline
    construction — the queue stays fully pending. Splitting the read into separate queries is the
    escape hatch: each single-scan query reads the queue normally and commits its files.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_remote_read_twice_{generate_random_string()}"
    view_name = f"test_remote_view_{generate_random_string()}"
    files_path = f"{table_name}_data"
    row_num = 10

    def put_file(i):
        values = "\n".join(f"{i * row_num + r},{i * row_num + r},{i * row_num + r}" for r in range(row_num)) + "\n"
        put_s3_file_content(started_cluster, f"{files_path}/test_{i}.csv", values.encode())

    # Park the polling from creation, as in the loopback test: the background lists and consumes nothing
    # while the test runs and the test is fully deterministic.
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            "s3queue_polling_min_timeout_ms": 3600000,
            "s3queue_polling_max_timeout_ms": 3600000,
            "s3queue_polling_backoff_ms": 3600000,
        },
    )
    node.query(f"CREATE VIEW {view_name} AS SELECT * FROM {table_name} UNION ALL SELECT * FROM {table_name}")

    remote = f"remote('127.0.0.1', 'default', '{view_name}')"
    select = f"SELECT count() FROM {remote} SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0, max_execution_time = 15"

    # The queue is empty: the double scan is rejected at pipeline construction and must not hang.
    error = node.query_and_get_error(select)
    assert "QUERY_NOT_ALLOWED" in error and "more than once" in error, error
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))

    # A populated queue: the double scan is rejected again, and nothing was read or committed.
    for i in range(4):
        put_file(i)
    error = node.query_and_get_error(select)
    assert "QUERY_NOT_ALLOWED" in error and "more than once" in error, error
    assert 0 == int(node.query(f"SELECT countIf(status = 'Processed') FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%'"))

    # Splitting the read into separate queries is the escape hatch: a single-scan query reads the
    # whole queue (every file has 10 rows, so 40 rows) and commits all the files.
    assert 40 == int(node.query(f"SELECT count() FROM {table_name}"))
    # The queue is fully consumed: a second (committing) select over it reads nothing.
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}"))
    # Every file is Processed and none is left pending.
    assert 4 == int(node.query(f"SELECT countIf(status = 'Processed') FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%'"))
    assert 0 == int(node.query(f"SELECT countIf(status != 'Processed') FROM system.s3queue_metadata_cache WHERE zookeeper_path ilike '%{table_name}%'"))

    node.query(f"DROP VIEW {view_name}")
    node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_opposite_order_loopback_compounds(started_cluster):
    """
    Two concurrent queries of the same shape with opposite join orders: each joins a local committing
    queue with a `remote` scan of the other queue (through a view), wrapped in a union with direct
    reads of both queues. With a hash join and `query_plan_join_swap_table = 'false'`, the `remote`
    scan is the join's build side: each view's pipeline fills it first, but the build side is blocked
    on the other view's queue lock, which the other view keeps holding while its own pipeline is
    gated on its build side. That cross-query wait cycle is detected in the wait graph (a family of
    queries is one top-level query; a holder whose unit makes no progress for a while counts as
    gated) and fails the waiting query with a clear error well before the user's timeout; a benign
    interleaving instead drains and both queries succeed. With the planner's default join side (the
    local scan as the build side), the same two queries always make progress and both succeed.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_a = f"test_opp_a_{generate_random_string()}"
    table_b = f"test_opp_b_{generate_random_string()}"
    view_ab = f"test_opp_vab_{generate_random_string()}"
    view_ba = f"test_opp_vba_{generate_random_string()}"

    for queue in (table_a, table_b):
        create_table(
            started_cluster,
            node,
            queue,
            "ordered",
            f"{queue}_data",
            format="x UInt32",
            additional_settings={
                "s3queue_processing_threads_num": 1,
                "commit_on_select": 1,
                "enable_hash_ring_filtering": 0,
                "s3queue_polling_min_timeout_ms": 3600000,
                "s3queue_polling_max_timeout_ms": 3600000,
                "s3queue_polling_backoff_ms": 3600000,
            },
        )

    # The sleep makes each view's local scan take its queue's lock before the build-side fill starts,
    # so the two views' lock orders are deterministic (opposite).
    node.query(f"CREATE VIEW {view_ab} AS WITH (SELECT sleep(1)) AS waited SELECT a.x + waited AS x FROM {table_a} AS a ALL INNER JOIN remote('127.0.0.1', 'default', '{table_b}') AS b ON a.x = b.x")
    node.query(f"CREATE VIEW {view_ba} AS WITH (SELECT sleep(1)) AS waited SELECT a.x + waited AS x FROM {table_b} AS a ALL INNER JOIN remote('127.0.0.1', 'default', '{table_a}') AS b ON a.x = b.x")

    def compound(local, other, view, swap):
        return (
            f"SELECT count() FROM (SELECT * FROM {local} UNION ALL SELECT * FROM {other} "
            f"UNION ALL SELECT * FROM remote('127.0.0.1', 'default', '{view}')) "
            "SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0, "
            "max_threads = 4, join_algorithm = 'hash', "
            f"query_plan_join_swap_table = '{swap}', max_execution_time = 20"
        )

    def run_concurrently(swap):
        results = {}

        def run(name, sql):
            t0 = time.monotonic()
            try:
                results[name] = ("ok", round(time.monotonic() - t0, 2), int(node.query(sql, timeout=60)), None)
            except Exception as e:
                results[name] = ("err", round(time.monotonic() - t0, 2), None, str(e))

        sql_a = compound(table_a, table_b, view_ab, swap)
        sql_b = compound(table_b, table_a, view_ba, swap)
        threads = [
            threading.Thread(target=run, args=("a", sql_a)),
            threading.Thread(target=run, args=("b", sql_b)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=90)
        assert not any(t.is_alive() for t in threads), "a query did not finish in time"
        return results

    # The forced remote build side: the opposite orders can form a cross-query deadlock (each view
    # keeps its queue's lock while its pipeline is gated on the other's build side). The engine
    # detects the cycle and fails the waiting query with a clear error well before the user's
    # timeout; a benign interleaving instead drains and both queries succeed. Either way: nothing
    # hangs, nothing is double-processed, and the queues stay readable.
    results = run_concurrently("false")
    for name in ("a", "b"):
        status, elapsed, count, err = results[name]
        if status == "ok":
            assert 0 == count, f"query {name}: {results[name]}"
        else:
            # Every deadlock-rejection message of the committing-select locks ends with
            # "split the read[s] into separate queries" (construction-time self-scan rejection,
            # same-query wait cycle, cross-query family cycle); which one fires is timing-dependent.
            assert "separate queries" in err, results[name]
            # Check the code, not a "TIMEOUT" substring: asan stack traces in the error text
            # contain "TimeoutType"; a raw timeout would be code 159, not the 620 rejection.
            assert "Code: 620" in err, f"query {name} failed without the clear rejection (a hang or wrong error): {results[name]}"
        assert elapsed < 15, f"query {name} ran too long (possible hang): {results[name]}"
    assert 0 == int(node.query(f"SELECT count() FROM {table_a}"))
    assert 0 == int(node.query(f"SELECT count() FROM {table_b}"))

    # The planner's default join side (local as the build side): the same two queries make progress
    # and both succeed; the queues are still empty.
    results = run_concurrently("true")
    for name in ("a", "b"):
        assert results[name][0] == "ok", f"query {name}: {results[name]}"
        assert 0 == results[name][2], results[name]

    # Two independent users with the same explicit query ID: `ProcessList` rejects a concurrent query that
    # reuses the id of a running query (same user: "already running"; different users: "already running by
    # user"), so the committing-select locks never see two independent same-id queries; the family identity
    # of the wait-graph walk (initial query id, address and start time, which a loopback secondary shares
    # with its initiator) keeps such queries apart regardless.
    node.query("CREATE USER sameid_probe IDENTIFIED BY 'sameid_probe'")
    node.query("GRANT SELECT ON *.* TO sameid_probe")
    second_outcome = []
    try:
        sql_sameid = f"SELECT count(), (SELECT sleep(5)) FROM {table_a} SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0, max_execution_time = 15"

        def run_first():
            node.query(sql_sameid, query_id="sameid-concurrent-probe", timeout=40)

        def run_second():
            # Record the outcome and assert on the main thread: an assertion raised inside this
            # thread is invisible (a wrong credential would fail the probe silently, verifying nothing).
            time.sleep(1)
            try:
                node.query(sql_sameid, user="sameid_probe", password="sameid_probe", query_id="sameid-concurrent-probe", timeout=40)
            except Exception as e:
                second_outcome.append(str(e))

        threads = [threading.Thread(target=run_first), threading.Thread(target=run_second)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=90)
        assert not any(t.is_alive() for t in threads), "the same-id queries did not finish in time"
        assert second_outcome, "the same-id probe query unexpectedly succeeded: ProcessList did not reject it"
        assert "already running" in second_outcome[0], f"the probe was rejected for the wrong reason: {second_outcome[0]}"
    finally:
        node.query("DROP USER IF EXISTS sameid_probe")

    node.query(f"DROP VIEW {view_ab}")
    node.query(f"DROP VIEW {view_ba}")
    node.query(f"DROP TABLE {table_a} SYNC")
    node.query(f"DROP TABLE {table_b} SYNC")


def test_committing_select_nested_loopback_join_over_empty_queues(started_cluster):
    """
    A single nested loopback join over empty committing queues at the initial query level:
    the outer query joins a local committing queue with a `remote` scan of a view that
    itself joins both queues, with the forced remote build side
    (`query_plan_join_swap_table = 'false'`). The outer query's local scan takes the
    queue's unit at pipeline construction and its pipeline is gated on the loopback
    child; the child's deferred acquisition then waits for the same unit, and its
    all-at-once batch wait can be blocked on a queue the child's own reader does not
    even read. The same-family wait cycle is detected in the wait graph (the edge
    points at the queue that actually blocks the batch), so the query fails with a
    clear error well before the user's timeout, instead of hanging.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_a = f"test_nested_a_{generate_random_string()}"
    table_b = f"test_nested_b_{generate_random_string()}"
    view_ab = f"test_nested_vab_{generate_random_string()}"

    for queue in (table_a, table_b):
        create_table(
            started_cluster,
            node,
            queue,
            "ordered",
            f"{queue}_data",
            format="x UInt32",
            additional_settings={
                "s3queue_processing_threads_num": 1,
                "commit_on_select": 1,
                "enable_hash_ring_filtering": 0,
                "s3queue_polling_min_timeout_ms": 3600000,
                "s3queue_polling_max_timeout_ms": 3600000,
                "s3queue_polling_backoff_ms": 3600000,
            },
        )

    node.query(f"CREATE VIEW {view_ab} AS SELECT a.x FROM {table_a} AS a ALL INNER JOIN {table_b} AS b ON a.x = b.x")

    t0 = time.monotonic()
    try:
        node.query(
            f"SELECT count() FROM {table_a} AS a ALL INNER JOIN "
            f"remote('127.0.0.1', 'default', '{view_ab}') AS b ON a.x = b.x "
            "SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0, "
            "join_algorithm = 'hash', query_plan_join_swap_table = 'false', max_execution_time = 30",
            timeout=60,
        )
        pytest.fail("expected the nested loopback join to be rejected, it succeeded")
    except Exception as e:
        elapsed = time.monotonic() - t0
        msg = str(e)
        assert "separate queries" in msg, f"no clear rejection message: {msg[:400]}"
        # Check the code, not a "TIMEOUT" substring: asan stack traces in the error text
        # contain "TimeoutType"; a raw timeout would be code 159, not the 620 rejection.
        assert "Code: 620" in msg, f"timed out or failed wrong (a hang, not a detected cycle): {msg[:400]}"
        assert elapsed < 25, f"rejected only after {elapsed:.1f}s (well past the ~2s walk grace, the raw timeout)"

    assert 0 == int(node.query(f"SELECT count() FROM {table_a}"))
    assert 0 == int(node.query(f"SELECT count() FROM {table_b}"))
    node.query(f"DROP VIEW {view_ab}")
    node.query(f"DROP TABLE {table_a} SYNC")
    node.query(f"DROP TABLE {table_b} SYNC")


def test_committing_select_slow_read_not_mistaken_for_deadlock(started_cluster):
    """
    A local + loopback `remote` read of one populated committing queue while the local
    reader parks 5s inside `generate` (the `object_storage_queue_sleep_in_generate`
    failpoint standing in for slow object-storage I/O). The parked reader's unit is
    idle for longer than the wait graph's grace period, but the reader is busy (inside
    `generate`), not gated by its pipeline: its edge must not be counted, so the
    loopback waiter simply waits and the query returns the full answer (the master
    equivalent: every row once), instead of a false-positive deadlock rejection.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_slowread_{generate_random_string()}"
    files_path = f"{table_name}_data"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"x\n1\n2\n3\n")
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        format="x UInt32",
        additional_settings={
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            "s3queue_polling_min_timeout_ms": 3600000,
            "s3queue_polling_max_timeout_ms": 3600000,
            "s3queue_polling_backoff_ms": 3600000,
        },
    )
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    try:
        t0 = time.monotonic()
        ans = int(
            node.query(
                f"SELECT count() FROM (SELECT * FROM {table_name} UNION ALL "
                f"SELECT * FROM remote('127.0.0.1', 'default', '{table_name}')) "
                "SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0, "
                "max_execution_time = 20",
                timeout=60,
            )
        )
        elapsed = time.monotonic() - t0
        assert 3 == ans, f"wrong answer {ans} (want 3: every row once)"
        assert elapsed < 18, f"took {elapsed:.1f}s (the slow read is ~5s, then the released wait)"
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")
        node.query(f"DROP TABLE {table_name} SYNC")


def test_committing_select_detach_recreate_same_keeper_path(started_cluster):
    """
    [Blocker] A DETACH followed by a CREATE of the same queue (same keeper_path) churns the
    metadata object: the detached table's object leaves the factory (its in-flight committing
    SELECT reader survives the shutdown until the current file ends), and the recreated table
    gets a fresh object. The committing-SELECT lock registry is keyed by the factory key of
    the keeper path (not by the metadata object), so the recreated table's background must
    wait for the old table's reader before it may advance the shared /processed pointer.

    q1 (commit_on_select=1, one prefix with a.csv + b.csv, 3 rows each): a committing SELECT
    on q1 parks 5s inside a.csv (the one-shot object_storage_queue_sleep_in_generate failpoint;
    the instance is reset before every test, so the failpoint is unconsumed here). While it is
    parked, q1 is DETACHed (returns while the reader is still inside the file) and the queue is
    recreated as q2 (fresh metadata, same keeper path, MV to a Memory table). The
    discriminating invariant is which commit WRITES the shared /processed pointer first:
    the engine creates the pointer node (Keeper data version 0) on the first commit, so
    under the fix the reader's commit of a.csv is the first write and q2's commit of b.csv
    can only land at data version >= 1; pre-fix, q2's fresh object could commit [a.csv,
    b.csv] as the first write and the node was created straight at b.csv (version 0). The
    test polls the node's (value, data version) and records the version at which b.csv was
    first observed — a fixed-time pointer sample is deliberately NOT used: the reader's
    commit lands before its result is delivered to the client, so a sample in that
    commit-to-return window looks like a bypass although every ordering guarantee held.
    The reader then commits a.csv (its scan ends at the DETACH shutdown) and q2 takes over
    from the pointer (b.csv only). Invariants in every variant: every row lands exactly
    once in total (the SELECT's count + the MV destination); q2's fresh metadata never
    claimed a.csv (after the DETACH only q2's object is visible in the factory-backed
    system.s3queue_metadata_cache); the queue keeps ingesting after the churn (d.csv); no
    LOGICAL_ERROR. Pre-fix: q2's background saw the fresh object's fresh lock state and
    committed b.csv while the reader was still inside a.csv — the pointer jumped from
    empty straight to b.csv — and the destination ended up with both files' rows.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    q1, q2 = f"test_churn1_{suffix}", f"test_churn2_{suffix}"
    dst2, mv2 = f"test_churn_dst_{suffix}", f"test_churn_mv_{suffix}"
    files_path = f"test_churn_{suffix}_data"
    zk_path = f"/clickhouse/test_churn_shared_{suffix}"
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"x\n1\n2\n3\n")
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"x\n4\n5\n6\n")

    common_settings = {
        "s3queue_processing_threads_num": 1,
        "commit_on_select": 1,
        "enable_hash_ring_filtering": 0,
        "use_persistent_processing_nodes": False,
        "s3queue_polling_min_timeout_ms": 100,
        "s3queue_polling_max_timeout_ms": 100,
        "s3queue_polling_backoff_ms": 100,
        "keeper_path": zk_path,
    }
    create_table(started_cluster, node, q1, "ordered", files_path, format="x UInt32", additional_settings=common_settings)
    res_a = {}
    res_a["done"], res_a["count"], res_a["err"] = False, 0, None

    def run_a():
        try:
            res_a["count"] = int(node.query(
                f"SELECT count() FROM {q1} SETTINGS stream_like_engine_allow_direct_select = 1",
                timeout=300,
            ).strip())
            res_a["err"] = None
        except Exception as e:
            res_a["err"] = str(e)
        res_a["done"] = True

    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_sleep_in_generate")
    # Baseline of the shared pointer's Keeper data version before any commit: the engine
    # creates the node (version 0) on the first commit, so a not-yet-created node is -1.
    baseline_row = node.query(
        f"SELECT value, version FROM system.zookeeper WHERE path = '{zk_path}' AND name = 'processed'"
    ).strip()
    baseline_version = -1
    if baseline_row:
        try:
            baseline_version = int(baseline_row.rsplit("\t", 1)[-1])
        except ValueError:
            baseline_version = -1
    try:
        th = threading.Thread(target=run_a, daemon=True)
        th.start()
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path = '{zk_path}' "
            f"AND file_name LIKE '%a.csv' AND status = 'Processing' AND rows_processed > 0",
            "1\n",
            timeout=60,
        )
        # The churn: DETACH while the reader is parked (returns immediately; the reader
        # survives the shutdown until the file ends), then recreate the queue as q2.
        node.query(f"DETACH TABLE {q1}")
        create_table(started_cluster, node, q2, "ordered", files_path, format="x UInt32", additional_settings=common_settings)
        node.query(f"CREATE TABLE {dst2} (x UInt32) ENGINE = Memory")
        node.query(f"CREATE MATERIALIZED VIEW {mv2} TO {dst2} AS SELECT * FROM {q2}")

        # Poll the shared pointer and record, for each file it points at, the Keeper data
        # VERSION of the node when the file was first observed: the engine creates the
        # node (version 0) on the first commit, then SETs it with a version check (1, 2,
        # ...). Under the fix the reader's commit is the first write, so q2's commit of
        # b.csv can only land at version >= 1 — pre-fix, q2's fresh object could commit
        # [a.csv, b.csv] as the FIRST write: the node was created straight at b.csv
        # (version 0) while the reader was still inside a.csv. (The node's value is
        # LastProcessedFileInfo JSON; the writer escapes slashes in the raw text.) A plain
        # point-in-time pointer sample is racy by itself: the reader's commit lands before
        # its result is delivered, so a sample in that commit-to-return window looks like a
        # bypass although every ordering guarantee held — the data version has no such
        # window: the version of the write that put b.csv there is immutable Keeper state.
        seen = []
        b_version = None
        deadline = time.time() + 180
        stable = 0
        last_raw = None
        while time.time() < deadline:
            row = node.query(
                f"SELECT value, version FROM system.zookeeper WHERE path = '{zk_path}' AND name = 'processed'"
            ).strip()
            raw = ""
            version = -1
            if row:
                parts = row.rsplit("\t", 1)
                raw = parts[0].strip()
                try:
                    version = int(parts[-1])
                except ValueError:
                    version = -1
            base = ""
            if raw:
                try:
                    base = json.loads(raw).get("file_path", "").rsplit("/", 1)[-1]
                except ValueError:
                    base = raw.rsplit("/", 1)[-1]
            if base and base not in seen:
                seen.append(base)
                if base == "b.csv":
                    b_version = version
                stable = 0
            if raw != last_raw:
                last_raw = raw
                stable = 0
            else:
                stable += 1
            if "b.csv" in seen or (res_a["done"] and stable >= 100):
                break
            time.sleep(0.1)
        if b_version is not None:
            assert b_version >= baseline_version + 1, (
                f"the shared /processed pointer was written straight at b.csv (node data "
                f"version {b_version} vs {baseline_version} before the reader started; values "
                f"first observed in order: {seen!r}) while the reader still holds the unit of "
                f"the path: the churned q2 bypassed the lock and committed before the "
                f"reader's commit")
        th.join(300)
        assert res_a["err"] is None, f"the committing SELECT errored: {res_a['err']}"
        # Final state: q2's fresh metadata never claimed a.csv from the reader (the claim is
        # exclusive; the unit gates q2's claim until the reader's reading ends).
        claimed = node.query(
            f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path = '{zk_path}' "
            f"AND file_name LIKE '%a.csv' AND status IN ('Processing', 'Processed')")
        assert claimed == "0\n", (
            f"churned q2 claimed a.csv into its fresh metadata (lock bypassed): {claimed!r}")
        # Let q2's background take over from the pointer (b.csv) and settle, then measure.
        dst2_prev = -1
        for _ in range(24):
            dst2_cur = int(node.query(f"SELECT count() FROM {dst2}").strip())
            if dst2_cur == dst2_prev:
                break
            dst2_prev = dst2_cur
            time.sleep(5)
        dst2_main = dst2_prev
        # Every row lands exactly once in total (the reader's result + q2's MV destination):
        # the reader committed a.csv, q2 took over from the pointer (b.csv).
        assert res_a["count"] + dst2_main == 6, (
            f"rows processed in total != 6 (duplicate or lost processing): "
            f"SELECT={res_a['count']}, MV destination={dst2_main}")
        # The queue must keep working after the churn.
        put_s3_file_content(started_cluster, f"{files_path}/d.csv", b"x\n7\n8\n9\n")
        assert_eq_with_retry(node, f"SELECT count() > {dst2_main} FROM {dst2}", "1\n", timeout=120)
        assert not node.contains_in_log("already processed, while expected it not to be")
        node.query(f"DROP TABLE IF EXISTS {mv2} SYNC")
        node.query(f"DROP TABLE IF EXISTS {q2} SYNC")
        node.query(f"DROP TABLE IF EXISTS {q1} SYNC")
        node.query(f"DROP TABLE IF EXISTS {dst2} SYNC")
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_sleep_in_generate")


def test_committing_select_partitioned_overtaken_cross_partition(started_cluster):
    """
    [Blocker, thread on ObjectStorageQueueSource.cpp] In a partitioned ordered queue (regex
    partitioning: a_001.csv and b_001.csv land in different partitions but in the same single
    bucket), a destination-less commit which read files of two partitions must not fail a file
    of a partition whose own processed pointer is still behind it, and must not advance that
    partition's pointer.

    table1 (commit_on_select, no MV) and table2 (same S3 prefix and keeper path, an MV to a
    Memory table) share one queue. The table2 background parks in the pausable
    `object_storage_queue_pause_in_background` failpoint, which sits before the insert pipeline
    build (and its `getDependencies()` capture of the batch's destination), so the test drops
    the MV while it is parked: the batch commits destination-less. While still parked, the test
    runs a committing SELECT on table1 over the single-row b_002.csv (it must not be empty: with
    `s3_skip_empty_files`, on by default, a 0-byte file is skipped by the reader after the
    iterator claimed it, so it commits nothing); the SELECT commits first, advancing only
    partition b's pointer to b_002.csv, and only then the background is released. The
    S3 listing and the claims both happen during pipeline execution, i.e. after the pointer
    landed, so the released batch contains a_001.csv only: b_002.csv is what the committing
    SELECT itself read (which is exactly what advanced the pointer), and b_001.csv sits strictly
    behind it — b_001.csv's rows were never read by anyone, the pointer contract of ordered mode
    hiding everything behind the pointer (the SELECT's filtered commit advanced it past b_001.csv
    without reading b_001.csv). The fix
    under test is what the destination-less commit does with a_001.csv: its own partition
    pointer (the /processed/a child node) does not exist, so a_001.csv must be returned to the
    queue (reset, re-readable) and the commit must not write /processed/a. The pre-fix code
    marked a_001.csv processed and advanced /processed/a, losing a_001.csv permanently.
    Re-attaching the MV afterwards must lead to a_001.csv being re-read and Processed, with its
    rows landing in the destination table; b_001.csv stays hidden behind partition b's pointer
    (it never gets a row in system.s3queue_metadata_cache: a file filtered out at listing time
    is never claimed, so it never enters the in-memory cache and is never delivered).
    A claimed-then-overtaken commit (a file claimed before the pointer passed it, marked
    Failed) is not reachable in this test because the claim happens after the listing: the
    local rig scenario `xpart` covers that variant with the one-shot
    `object_storage_queue_sleep_in_generate` failpoint on a fresh server.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    table1 = f"test_crosspart1_{suffix}"
    table2 = f"test_crosspart2_{suffix}"
    dst = f"test_crosspart_dst_{suffix}"
    mv = f"test_crosspart_mv_{suffix}"
    files_path = f"test_crosspart_{suffix}_data"
    zk_path = f"/clickhouse/test_crosspart_shared_{suffix}"

    put_s3_file_content(started_cluster, f"{files_path}/a_001.csv", "".join(f"{i}\n" for i in range(1, 101)).encode())
    put_s3_file_content(started_cluster, f"{files_path}/b_001.csv", "".join(f"{i}\n" for i in range(101, 202)).encode())

    # table1 and table2 share one S3 prefix and one keeper path, so they commit against the
    # same /processed node and the same /processed/<partition> children.
    common_settings = {
        "s3queue_processing_threads_num": 1,
        "commit_on_select": 1,
        "enable_hash_ring_filtering": 0,
        "use_persistent_processing_nodes": False,
        "s3queue_polling_min_timeout_ms": 100,
        "s3queue_polling_max_timeout_ms": 100,
        "s3queue_polling_backoff_ms": 100,
        "keeper_path": zk_path,
    }

    def create_partitioned(name):
        create_table(
            started_cluster,
            node,
            name,
            mode="ordered",
            files_path=files_path,
            format="x UInt32",
            additional_settings=common_settings,
            partitioning_mode="regex",
            partition_regex=r"(?P<host>[^_]+)_(?P<seq>\d+)",
            partition_component="host",
        )

    # Enable before any queue table exists: the table2 background's first batch must park in
    # the failpoint instead of slipping through before the enable takes effect.
    node.query("SYSTEM ENABLE FAILPOINT object_storage_queue_pause_in_background")
    try:
        node.query(f"CREATE TABLE {dst} (x UInt32) ENGINE = Memory")
        create_partitioned(table1)
        create_partitioned(table2)
        node.query(f"CREATE MATERIALIZED VIEW {mv} TO {dst} AS SELECT * FROM {table2}")

        # The table2 background starts its batch and parks before the insert pipeline is built
        # (no files claimed yet: the claim happens in the source at execution).
        node.query("SYSTEM WAIT FAILPOINT object_storage_queue_pause_in_background PAUSE", timeout=120)

        # While parked: drop the destination, so the batch's `getDependencies()` capture (below
        # the failpoint) is 0 and the commit will be destination-less.
        node.query(f"DROP VIEW {mv} SYNC")

        # b_002.csv is a single row: an empty (0-byte) file would not work, because
        # `s3_skip_empty_files` (on by default) makes the reader skip a 0-byte file after the
        # iterator already claimed it, so an empty file commits nothing.
        put_s3_file_content(started_cluster, f"{files_path}/b_002.csv", b"300\n")

        sel_errors = []

        def committing_select():
            try:
                assert (
                    "1"
                    == node.query(
                        f"SELECT count() FROM {table1} WHERE _file = 'b_002.csv' SETTINGS stream_like_engine_allow_direct_select = 1",
                        timeout=60,
                    ).strip()
                )
            except Exception as e:
                sel_errors.append(repr(e))

        sel_thread = threading.Thread(target=committing_select)
        sel_thread.start()
        sel_thread.join(120)
        assert not sel_thread.is_alive() and not sel_errors, f"the committing SELECT did not commit b_002.csv: {sel_errors}"

        # Ensure the committing SELECT's commit has landed before releasing the background:
        # partition b's pointer = b_002.csv. The released background lists after the pointer,
        # so its batch is [a_001.csv] only (b_001.csv and b_002.csv are covered by it).
        assert_eq_with_retry(
            node,
            f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/processed' AND name = 'b'",
            f"{files_path}/b_002.csv",
            retry_count=120,
            sleep_time=0.5,
        )

        # Release the background: it builds the destination-less pipeline, lists and claims
        # a_001.csv (b_001.csv and b_002.csv are filtered out at listing time), reads it
        # (the rows are discarded), and commits the batch destination-less.
        node.query("SYSTEM NOTIFY FAILPOINT object_storage_queue_pause_in_background")

        # b_001.csv was filtered out at listing time (partition b's pointer is ahead of it):
        # a filtered file never enters the metadata cache, so it has no row at all (not even a
        # 'None' status row) and no failed node; its rows were never delivered — the pointer
        # contract of ordered mode.
        assert_eq_with_retry(
            node,
            "SELECT status FROM system.s3queue_metadata_cache WHERE file_name = 'b_001.csv'",
            "",
            retry_count=60,
            sleep_time=0.5,
        )

        # Ground truth right after the destination-less commit: a_001.csv must not be Failed
        # (its own partition pointer does not hide it), must have no failed node, and the
        # destination-less commit must not have written the /processed/a node.
        failed_nodes = node.query(f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/failed'")
        failed_files = [v for v in (line.strip() for line in failed_nodes.splitlines()) if v]
        assert not any("a_001.csv" in v for v in failed_files), f"a_001.csv has a failed node, it was lost permanently: {failed_files}"
        assert not any("b_001.csv" in v for v in failed_files), f"b_001.csv has a failed node, it was filtered out at listing time and never read: {failed_files}"
        a001 = node.query("SELECT status FROM system.s3queue_metadata_cache WHERE file_name = 'a_001.csv'").strip()
        assert a001 != "Failed", f"a_001.csv was marked Failed although its own partition pointer is behind it (status: {a001!r})"
        part_a = node.query(f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/processed' AND name = 'a'").strip()
        assert part_a == "", f"the destination-less commit advanced /processed/a to {part_a!r}; a_001.csv is hidden behind it and was lost"
        # Nothing persisted in the destination-less pass: the rows were discarded.
        assert "0" == node.query(f"SELECT count() FROM {dst}").strip()

        # Re-attach the destination: the released background builds its next batch
        # (a_001.csv) with the MV attached, so the re-read persists and the rows land in the
        # destination table. b_001.csv stays hidden behind partition b's pointer: it is
        # filtered out at every listing, so it keeps no metadata cache row and is never
        # delivered.
        node.query(f"CREATE MATERIALIZED VIEW {mv} TO {dst} AS SELECT * FROM {table2}")
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_pause_in_background")
        assert_eq_with_retry(
            node,
            "SELECT status FROM system.s3queue_metadata_cache WHERE file_name = 'a_001.csv'",
            "Processed",
            retry_count=240,
            sleep_time=0.5,
        )
        assert_eq_with_retry(
            node,
            f"SELECT count() FROM {dst}",
            "100",
            retry_count=60,
            sleep_time=0.5,
        )
        assert_eq_with_retry(
            node,
            "SELECT status FROM system.s3queue_metadata_cache WHERE file_name = 'b_001.csv'",
            "",
            retry_count=10,
            sleep_time=0.5,
        )
    finally:
        node.query("SYSTEM DISABLE FAILPOINT object_storage_queue_pause_in_background")
        node.query(f"DROP VIEW IF EXISTS {mv} SYNC")
        node.query(f"DROP TABLE IF EXISTS {table1} SYNC")
        node.query(f"DROP TABLE IF EXISTS {table2} SYNC")
        node.query(f"DROP TABLE IF EXISTS {dst} SYNC")


def test_committing_select_keyless_file_processed_node_at_bucket_path(started_cluster):
    """
    A file whose name yields no partition key (a REGEX that misses the basename, or a HIVE
    file that sits outside any partition directory) still has to be tracked as processed.
    Its processed node must BE the bucket's processed path: the max-file pointer commit
    lands on the real /processed node, and after a metadata reload a keyless file hidden
    behind that pointer stays hidden. A keyless file whose processed node was a phantom
    child of the bucket path looked unread on a reload (its phantom node was empty) and a
    max-file commit could rewrite the bucket pointer to a phantom trailing-slash node.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]

    def csv10(offset):
        return ("\n".join(f"{i},{i + offset},{i + 2 * offset}" for i in range(10)) + "\n").encode()

    def pointer_value(zk_path):
        # The value lives on the /processed node ITSELF (system.zookeeper returns only
        # children). Read hex(value): the client's default TSV output doubles the JSON's
        # `\/`-escaped separators, which a json.loads below would surface as backslashes.
        hx = node.query(
            f"SELECT hex(value) FROM system.zookeeper WHERE path = '{zk_path}' AND name = 'processed'"
        ).strip()
        return bytes.fromhex(hx).decode() if hx else ""

    def pointer_file(zk_path):
        # The node's value is LastProcessedFileInfo JSON; the writer escapes slashes in the
        # raw text (`\/`), so a plain substring match would never hit — parse it instead.
        raw = pointer_value(zk_path).strip()
        if not raw:
            return ""
        return json.loads(raw)["file_path"]

    def partition_children(zk_path):
        ans = node.query(f"SELECT name FROM system.zookeeper WHERE path = '{zk_path}/processed'")
        return [name for name in ans.split() if name]

    # --- REGEX variant: the keyless file (no _digits in the basename) is the batch max ---
    table_name = f"test_keyless_regex_{generate_random_string()}"
    zk_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data/data"
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_buckets": 1,
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            "deduplication_v2": 0,
            "partitioning_mode": "regex",
            "partition_regex": r"(?P<host>[^_]+)_(?P<seq>[0-9]+)",
            "partition_component": "host",
        },
        hive_partitioning_path="*",
    )
    put_s3_file_content(started_cluster, f"{files_path}/nomatch.csv", csv10(0))
    put_s3_file_content(started_cluster, f"{files_path}/a9_001.csv", csv10(100))

    assert 20 == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    # The bucket pointer sits at the keyless max, in the processed node itself (its
    # file_path is the full object key, relative to the bucket root).
    assert pointer_file(zk_path) == f"{files_path}/nomatch.csv", pointer_value(zk_path)
    # Only the keyed file has a partition child; no phantom child for the keyless file.
    assert partition_children(zk_path) == ["a9"], partition_children(zk_path)

    # A new keyed file beyond the keyless max: only it may be re-delivered.
    put_s3_file_content(started_cluster, f"{files_path}/z9_001.csv", csv10(200))
    assert 10 == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    assert pointer_file(zk_path) == f"{files_path}/z9_001.csv", pointer_value(zk_path)
    # The partition child node holds the plain path (no JSON wrapper, no escaping).
    a9_value = node.query(f"SELECT value FROM system.zookeeper WHERE path = '{zk_path}/processed' AND name = 'a9'")
    assert a9_value.strip() == f"{files_path}/a9_001.csv", a9_value

    # A reload must treat the keyless file as hidden behind the pointer (pre-fix: unread).
    node.query(f"DETACH TABLE {table_name} SYNC")
    node.query(f"ATTACH TABLE {table_name}")
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    node.query(f"DROP TABLE {table_name} SYNC")

    # --- HIVE variant: a file at the data root is keyless and the batch max ---
    table_name = f"test_keyless_hive_{generate_random_string()}"
    zk_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data/data"
    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        additional_settings={
            "s3queue_buckets": 1,
            "s3queue_processing_threads_num": 1,
            "commit_on_select": 1,
            "enable_hash_ring_filtering": 0,
            "deduplication_v2": 0,
            "partitioning_mode": "hive",
        },
        # `**` also matches the nested host=a/ level; a plain `*` would not list it.
        hive_partitioning_path="**",
    )
    put_s3_file_content(started_cluster, f"{files_path}/z_root.csv", csv10(0))
    put_s3_file_content(started_cluster, f"{files_path}/host=a/f1.csv", csv10(100))

    assert 20 == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    assert pointer_file(zk_path) == f"{files_path}/z_root.csv", pointer_value(zk_path)
    assert partition_children(zk_path) == ["host=a"], partition_children(zk_path)

    node.query(f"DETACH TABLE {table_name} SYNC")
    node.query(f"ATTACH TABLE {table_name}")
    assert 0 == int(node.query(f"SELECT count() FROM {table_name}", timeout=120))
    node.query(f"DROP TABLE {table_name} SYNC")


def test_background_commit_with_null_destination_view_advances_pointer(started_cluster):
    """
    A materialized view whose destination is a `Null`-engine table ends the insert pipeline in the
    same `NullSinkToStorage` as the no-views fallback. The background batch must still count its
    rows as persisted (the view attached by the insert dependencies builder consumes them, and the
    `Null` target discards them on purpose): the batch writes the processed pointer, and the file
    is consumed once. Classifying the batch from the pipeline's sinks alone would treat it as
    destination-less, write no pointer, and the same file would be re-read forever.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    table_name = f"test_nullview_{generate_random_string()}"
    zk_path = f"/clickhouse/test_{table_name}"
    files_path = f"{table_name}_data"
    sink = f"{table_name}_sink"
    mv = f"{table_name}_mv"

    def pointer_value():
        # The value lives on the /processed node ITSELF (system.zookeeper returns only its children)
        # and is LastProcessedFileInfo JSON; hex(value) is transport-transparent under any client
        # format, so the JSON's `\/`-separators cannot surface as backslashes after json.loads.
        hx = node.query(
            f"SELECT hex(value) FROM system.zookeeper WHERE path = '{zk_path}' AND name = 'processed'"
        ).strip()
        return bytes.fromhex(hx).decode() if hx else ""

    def pointer_file():
        raw = pointer_value().strip()
        if not raw:
            return ""
        return json.loads(raw)["file_path"]

    def cache_status(file_name, status):
        return (
            f"SELECT count() FROM system.s3queue_metadata_cache WHERE zookeeper_path = '{zk_path}' "
            f"AND file_name = '{file_name}' AND status = '{status}'"
        )

    create_table(
        started_cluster,
        node,
        table_name,
        "ordered",
        files_path,
        format="x UInt32",
        additional_settings={
            "s3queue_buckets": 1,
            "s3queue_processing_threads_num": 1,
            "enable_hash_ring_filtering": 0,
            "s3queue_polling_min_timeout_ms": 100,
            "s3queue_polling_max_timeout_ms": 100,
            "s3queue_polling_backoff_ms": 100,
            "keeper_path": zk_path,
        },
    )
    put_s3_file_content(started_cluster, f"{files_path}/a.csv", b"".join(f"{i}\n".encode() for i in range(1, 101)))
    node.query(f"CREATE TABLE {sink} (x UInt32) ENGINE = Null")

    # Without a view the background never claims the file; attaching the view (to a `Null` table)
    # activates it, and the batch must commit as persisted.
    node.query(f"CREATE MATERIALIZED VIEW {mv} TO {sink} AS SELECT * FROM {table_name}")
    assert_eq_with_retry(node, cache_status("a.csv", "Processed"), "1", retry_count=240, sleep_time=0.5)
    # The pointer names a.csv: the pre-fix sink-only classification would write no pointer here.
    assert pointer_file() == f"{files_path}/a.csv", pointer_value()
    # One-shot consumption: many more polling cycles must not re-read a.csv (a destination-less
    # misclassification would return it for a re-read and the pointer would stay absent).
    time.sleep(5)
    assert pointer_file() == f"{files_path}/a.csv", pointer_value()
    assert_eq_with_retry(node, cache_status("a.csv", "Processed"), "1", retry_count=10, sleep_time=0.5)

    # The pointer only moves forward: a new file advances it, and a.csv is not re-read.
    put_s3_file_content(started_cluster, f"{files_path}/b.csv", b"500\n")
    assert_eq_with_retry(node, cache_status("b.csv", "Processed"), "1", retry_count=240, sleep_time=0.5)
    assert pointer_file() == f"{files_path}/b.csv", pointer_value()
    assert_eq_with_retry(node, cache_status("a.csv", "Processed"), "1", retry_count=10, sleep_time=0.5)

    node.query(f"DROP VIEW IF EXISTS {mv} SYNC")
    node.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    node.query(f"DROP TABLE IF EXISTS {sink} SYNC")


def test_committing_select_constant_false_join_removed_queue_loopback(started_cluster):
    """
    A constant-false LEFT JOIN short-circuits the non-preserved queue's read step to
    ReadNothingStep, but the queue was already registered in the query's
    CommittingSelectLocks at plan build. The surviving reader's batch acquisition
    took a unit for that queue too, with no reader to ever release it, so the
    UNION ALL loopback branch reading the same queue waited on an orphan unit and
    the wait-graph check rejected the query with QUERY_NOT_ALLOWED. The orphan
    unit must be dropped when the last live reader finishes, so the query returns
    zero and both queues stay readable.
    """
    node = started_cluster.instances["instance_without_keeper_fault_injection"]
    suffix = generate_random_string()
    q1 = f"test_cfjoin_q1_{suffix}"
    q2 = f"test_cfjoin_q2_{suffix}"
    files_path1 = f"{q1}_data"
    files_path2 = f"{q2}_data"

    for name, files_path in ((q1, files_path1), (q2, files_path2)):
        create_table(
            started_cluster,
            node,
            name,
            "ordered",
            files_path,
            format="x UInt64",
            additional_settings={
                "s3queue_buckets": 1,
                "s3queue_processing_threads_num": 1,
                "commit_on_select": 1,
                "enable_hash_ring_filtering": 0,
                "deduplication_v2": 0,
            },
        )

    result = node.query(
        f"""
        SELECT count()
        FROM (
            SELECT a.x FROM {q1} AS a LEFT JOIN {q2} AS b ON a.x = b.x AND 1 = 2
            UNION ALL
            SELECT x FROM remote('127.0.0.1', currentDatabase(), '{q2}')
        )
        SETTINGS stream_like_engine_allow_direct_select = 1,
                 prefer_localhost_replica = 0, make_distributed_plan = 0,
                 query_plan_short_circuit_constant_false_join = 1,
                 query_plan_remove_unused_joins = 0, max_threads = 4,
                 max_execution_time = 10
        """,
        timeout=60,
    )
    assert 0 == int(result), f"expected 0 for empty queues, got {result!r}"

    # Both queues remain readable and committing after the short-circuited query.
    put_s3_file_content(started_cluster, f"{files_path1}/a.csv", b"1\n2\n")
    put_s3_file_content(started_cluster, f"{files_path2}/a.csv", b"3\n4\n5\n")
    assert 2 == int(node.query(f"SELECT count() FROM {q1}", timeout=60))
    assert 3 == int(node.query(f"SELECT count() FROM {q2}", timeout=60))
    assert 0 == int(node.query(f"SELECT count() FROM {q1}"))
    assert 0 == int(node.query(f"SELECT count() FROM {q2}"))

    node.query(f"DROP TABLE {q1} SYNC")
    node.query(f"DROP TABLE {q2} SYNC")
