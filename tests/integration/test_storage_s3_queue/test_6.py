import logging
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.s3_queue_common import (
    put_s3_file_content,
    put_azure_file_content,
    create_table,
    create_mv,
    generate_random_string,
)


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


def put_file_content(started_cluster, engine_name, file_path, values_csv):
    if engine_name == "S3Queue":
        put_s3_file_content(started_cluster, file_path, values_csv)
    else:
        put_azure_file_content(started_cluster, file_path, values_csv)


def wait_for_keeper_commit(zk, keeper_path):
    # Rows reach the destination table before the keeper commit, which writes the
    # processed pointer and removes the file's `processing` node in one request.
    processing = f"{keeper_path}/processing"
    for _ in range(300):
        if not zk.exists(processing) or not zk.get_children(processing):
            return
        time.sleep(0.2)
    assert not zk.get_children(processing), zk.get_children(processing)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "instance",
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml"
            ],
            with_minio=True,
            with_azurite=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
            ],
            stay_alive=True,
        )
        cluster.add_instance(
            "instance2",
            user_configs=[
                "configs/users.xml",
                "configs/enable_keeper_fault_injection.xml"
            ],
            with_minio=True,
            with_zookeeper=True,
            main_configs=[
                "configs/zookeeper.xml",
                "configs/s3queue_log.xml",
                "configs/remote_servers.xml",
            ],
            stay_alive=True,
        )

        logging.info("Starting cluster...")
        cluster.start()
        logging.info("Cluster started")

        yield cluster
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("hosts", [1, 2])
@pytest.mark.parametrize("processing_threads_num", [1, 16])
@pytest.mark.parametrize("buckets", [0, 4])
@pytest.mark.parametrize("engine_name", ["S3Queue",
                                         "AzureQueue",
                                         ])
def test_ordered_mode_with_hive(started_cluster, engine_name, processing_threads_num, buckets, hosts):

    is_single_thread = (buckets==0 and processing_threads_num==1)
    if is_single_thread and hosts > 1:
        pytest.skip("Single thread with multiple hosts is not supported")

    instances = [started_cluster.instances["instance"]]
    if hosts == 2:
        instances.append(started_cluster.instances["instance2"])

    table_name = (
        f"test_prefix_mode_{engine_name}_{generate_random_string()}"
    )
    dst_table_name = f"{table_name}_dst"
    files_path = f"{table_name}_data"
    keeper_path = f"/clickhouse/test_{table_name}_{generate_random_string()}"

    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Amsterdam/file1.csv", b"1,1,1\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Amsterdam/file3.csv", b"1,1,3\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Copenhagen/file1.csv", b"1,3,1\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Copenhagen/file3.csv", b"1,3,3\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-03/city=Amsterdam/file1.csv", b"3,1,1\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-03/city=Amsterdam/file3.csv", b"3,1,3\n")

    for node in instances:
        create_table(
            started_cluster,
            node,
            table_name,
            "ordered",
            files_path,
            additional_settings={
                "s3queue_loading_retries": 3,
                "keeper_path": keeper_path,
                "polling_max_timeout_ms": 5000,
                "polling_backoff_ms": 1000,
                "processing_threads_num": processing_threads_num,
                "buckets": buckets,
            },
            engine_name=engine_name,
            hive_partitioning_path="date=*/city=*/",
            hive_partitioning_columns="date Date, city String",
        )
        create_mv(node, table_name, dst_table_name, virtual_columns="date Date, city String")

    # Wait for tables to be created and queryable on all instances
    # Check MV existence - if MV exists, then S3Queue and dst tables must also exist
    for node in instances:
        for _ in range(10):
            try:
                node.query(f"EXISTS TABLE {table_name}_mv")
                break
            except:
                time.sleep(0.5)

    zk = started_cluster.get_kazoo_client("zoo1")

    def compare_data(data, expected_data):
        data = data.strip().split("\n")
        data.sort()
        if is_single_thread == 1:
            assert data == expected_data, f"Expected: {expected_data}, got: {data}"
        else:
            for expected_line in expected_data:
                assert data.count(expected_line) == 1, f"Expected exacly one element '{expected_line}', got: {data}"

    def wait_for_data(dst_table_name, expected_data, columns="column1, column2, column3"):
        for i in range(300):
            data = ""
            for node in instances:
                data += node.query(f"SELECT {columns} FROM {dst_table_name} ORDER BY {columns} FORMAT CSV")
            data_lines = data.strip().split("\n")
            missing = [row for row in expected_data if row not in data_lines]
            if not missing:
                break
            print(f"{len(expected_data) - len(missing)}/{len(expected_data)}")
            time.sleep(0.2)

    expected_data = [
        '1,1,1,"2025-01-01","Amsterdam"',
        '1,1,3,"2025-01-01","Amsterdam"',
        '1,3,1,"2025-01-01","Copenhagen"',
        '1,3,3,"2025-01-01","Copenhagen"',
        '3,1,1,"2025-01-03","Amsterdam"',
        '3,1,3,"2025-01-03","Amsterdam"',
    ]
    wait_for_data(dst_table_name, expected_data, "column1, column2, column3, date, city")

    data = ""
    for node in instances:
        data += node.query(f"SELECT column1, column2, column3, date, city FROM {dst_table_name} ORDER BY column1, column2, column3 FORMAT CSV")
    compare_data(data, expected_data)

    # Add new files to same partitions
    # One in the middle and one in the end
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Amsterdam/file2.csv", b"1,1,2\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Amsterdam/file4.csv", b"1,1,4\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Copenhagen/file2.csv", b"1,3,2\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Copenhagen/file4.csv", b"1,3,4\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-03/city=Amsterdam/file2.csv", b"3,1,2\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-03/city=Amsterdam/file4.csv", b"3,1,4\n")

    # Only new files on the end (file4.csv) should be visible
    expected_data = [
        "1,1,1",
        "1,1,3",
        "1,1,4",
        "1,3,1",
        "1,3,3",
        "1,3,4",
        "3,1,1",
        "3,1,3",
        "3,1,4",
    ]
    wait_for_data(dst_table_name, expected_data)

    # With buckets we can get some files from the middle, if those files are last in bucket, but not global last.
    # It depends of hashes of file paths.
    if not is_single_thread:
        wait_for_keeper_commit(zk, keeper_path)

    data = ""
    for node in instances:
        data += node.query(f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3 FORMAT CSV")
    compare_data(data, expected_data)

    # Add new city and new date
    # All should be visible
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Berlin/file2.csv", b"1,2,2\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Berlin/file4.csv", b"1,2,4\n")
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-02/city=Amsterdam/file2.csv", b"2,1,2\n")

    expected_data += [
        "1,2,2",
        "1,2,4",
        "2,1,2",
    ]
    expected_data.sort()
    wait_for_data(dst_table_name, expected_data)
    if not is_single_thread:
        wait_for_keeper_commit(zk, keeper_path)

    data = ""
    for node in instances:
        data += node.query(f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3 FORMAT CSV")
    compare_data(data, expected_data)

    instances[0].restart_clickhouse()

    data = ""
    for node in instances:
        data += node.query(f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3 FORMAT CSV")
    compare_data(data, expected_data)

    # Add some records
    # Only few should be visible
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-02/city=Amsterdam/file1.csv", b"2,1,1\n") # Skipped
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-02/city=Amsterdam/file3.csv", b"2,1,3\n") # Added
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Berlin/file1.csv", b"1,2,1\n") # Skipped
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Berlin/file3.csv", b"1,2,3\n") # Skipped
    put_file_content(started_cluster, engine_name, f"{files_path}/date=2025-01-01/city=Berlin/file5.csv", b"1,2,5\n") # Added

    expected_data += [
        "1,2,5",
        "2,1,3",
    ]
    expected_data.sort()
    wait_for_data(dst_table_name, expected_data)

    if not is_single_thread:
        time.sleep(10)

    data = ""
    for node in instances:
        data += node.query(f"SELECT column1, column2, column3 FROM {dst_table_name} ORDER BY column1, column2, column3 FORMAT CSV")
    compare_data(data, expected_data)

    processed_nodes = []
    if is_single_thread:
        processed_nodes = zk.get_children(f"{keeper_path}/processed")
    else:
        for i in range(buckets if buckets > 0 else processing_threads_num):
            # Files are linked to buckets by hash of file path.
            # Path contains random table name, so distributing files to buckets is not predictable.
            # In rare case bucket can have zero processed files.
            if not zk.exists(f"{keeper_path}/buckets/{i}/processed"):
                continue
            bucket_nodes = zk.get_children(f"{keeper_path}/buckets/{i}/processed")
            for node in bucket_nodes:
                if node not in processed_nodes:
                    processed_nodes.append(node)
    processed_nodes.sort()
    expected_nodes = [
        "date=2025-01-01_city=Amsterdam",
        "date=2025-01-01_city=Berlin",
        "date=2025-01-01_city=Copenhagen",
        "date=2025-01-02_city=Amsterdam",
        "date=2025-01-03_city=Amsterdam",
    ]
    assert processed_nodes == expected_nodes


@pytest.mark.parametrize("engine_name,mode", [("S3Queue", "hive"), ("AzureQueue", "")])
def test_ordered_quoted_hive_checkpoint(started_cluster, engine_name, mode):
    node = started_cluster.instances["instance"]
    zk = started_cluster.get_kazoo_client("zoo1")
    table = f"quoted_hive_{generate_random_string()}"
    dst = f"{table}_dst"
    root = f"{table}_data"
    keeper = f"/clickhouse/test_{table}"
    processed = f"{keeper}/processed"

    # Let the queue create its bucket metadata and obtain the engine's path prefix.
    put_file_content(started_cluster, engine_name, f"{root}/p=seed/a.csv", b"0,0,0\n")
    create_table(
        started_cluster,
        node,
        table,
        "ordered",
        root,
        additional_settings={
            "keeper_path": keeper,
            "processing_threads_num": 1,
            "buckets": 1,
            # Checkpoint partitioning alone does not populate p from the path.
            "use_hive_partitioning": True,
        },
        engine_name=engine_name,
        hive_partitioning_path="p=*/",
        hive_partitioning_columns="p String",
        partitioning_mode=mode,
    )
    create_mv(node, table, dst, virtual_columns="p String")

    def wait_for_pointer(path, suffix):
        for _ in range(300):
            if zk.exists(path):
                value = zk.get(path)[0]
                if value.endswith(suffix):
                    return value
            time.sleep(0.2)
        pytest.fail(f"Missing checkpoint {path} ending in {suffix!r}")

    seed = wait_for_pointer(f"{processed}/p=seed", b"p=seed/a.csv")
    node.query(f"DROP TABLE {table}_mv SYNC")

    # The pre-upgrade key omits the closing quote. The stored path includes it.
    legacy = f'{processed}/p="hello'
    retained = seed.removesuffix(b"p=seed/a.csv") + b'p="hello"/a.csv'
    zk.create(legacy, retained)
    put_file_content(started_cluster, engine_name, f'{root}/p="hello"/a.csv', b"1,1,1\n")
    put_file_content(started_cluster, engine_name, f'{root}/p="hello"/b.csv', b"2,2,2\n")
    create_mv(node, table, dst, virtual_columns="p String", dst_table_exists=True)

    wait_for_pointer(legacy, b'p="hello"/b.csv')
    assert not zk.exists(f'{processed}/p="hello"')
    assert node.query(f"SELECT column1 FROM {dst} ORDER BY column1") == "0\n2\n"
