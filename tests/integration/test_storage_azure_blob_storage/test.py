#!/usr/bin/env python3

import functools
import gzip
import io
import os
import random
import re
import threading
import time
from datetime import datetime, timedelta

import pytest
from azure.storage.blob import (
    BlobServiceClient,
    ContainerSasPermissions,
    generate_container_sas,
)

from helpers.cluster import ClickHouseCluster
from helpers.mock_servers import start_mock_servers
from helpers.test_tools import TSV, assert_logs_contain_with_retry
from helpers.utility import SafeThread


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            main_configs=[
                "configs/named_collections.xml",
                "configs/schema_cache.xml",
                "configs/blob_log.xml",
                "configs/dynamic_disk_include.xml",
                "configs/dynamic_disk_include_source.xml",
                "configs/system_table_disks.xml",
            ],
            user_configs=["configs/disable_profilers.xml", "configs/users.xml", "configs/sync_inserts.xml"],
            with_azurite=True,
            stay_alive=True,
        )
        cluster.start()
        container_client = cluster.blob_service_client.get_container_client("cont")
        container_client.create_container()
        yield cluster
    finally:
        cluster.shutdown()


def azure_query(
    node, query, expect_error=False, try_num=10, settings={}, query_on_retry=None, user=None
):
    for i in range(try_num):
        try:
            if expect_error:
                return node.query_and_get_error(query, settings=settings, user=user)
            else:
                return node.query(query, settings=settings, user=user)
        except Exception as ex:
            retriable_errors = [
                "DB::Exception: Azure::Core::Http::TransportException: Connection was closed by the server while trying to read a response",
                "DB::Exception: Azure::Core::Http::TransportException: Connection closed before getting full response or response is less than expected",
                "DB::Exception: Azure::Core::Http::TransportException: Connection was closed by the server while trying to read a response",
                "DB::Exception: Azure::Core::Http::TransportException: Error while polling for socket ready read",
                "Azure::Core::Http::TransportException, e.what() = Connection was closed by the server while trying to read a response",
                "Azure::Core::Http::TransportException, e.what() = Connection closed before getting full response or response is less than expected",
                "Azure::Core::Http::TransportException, e.what() = Connection was closed by the server while trying to read a response",
                "Azure::Core::Http::TransportException, e.what() = Error while polling for socket ready read",
            ]
            retry = False
            for error in retriable_errors:
                if error in str(ex):
                    retry = True
                    print(f"Try num: {i}. Having retriable error: {ex}")
                    time.sleep(i)
                    break
            if not retry or i == try_num - 1:
                raise Exception(ex)
            if query_on_retry is not None:
                node.query(query_on_retry)
            continue


def get_azure_file_content(filename, port):
    container_name = "cont"
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
        f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
    )
    blob_service_client = BlobServiceClient.from_connection_string(
        str(connection_string)
    )
    container_client = blob_service_client.get_container_client(container_name)
    blob_client = container_client.get_blob_client(filename)
    download_stream = blob_client.download_blob()
    return download_stream.readall().decode("utf-8")


def put_azure_file_content(filename, port, data):
    container_name = "cont"
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
        f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
    )
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    try:
        container_client = blob_service_client.create_container(container_name)
    except:
        container_client = blob_service_client.get_container_client(container_name)

    blob_client = container_client.get_blob_client(filename)
    buf = io.BytesIO(data)
    blob_client.upload_blob(buf)


@pytest.fixture(autouse=True, scope="function")
def delete_all_files(cluster):
    port = cluster.env_variables["AZURITE_PORT"]
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
        f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
    )
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    containers = blob_service_client.list_containers()
    for container in containers:
        container_client = blob_service_client.get_container_client(container)
        blob_list = container_client.list_blobs()
        for blob in blob_list:
            print(blob)
            blob_client = container_client.get_blob_client(blob)
            blob_client.delete_blob()

        assert len(list(container_client.list_blobs())) == 0

    yield


def generate_sas_token(cluster):
    sas_token = generate_container_sas(
        account_name="devstoreaccount1",
        account_key="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
        container_name="cont",
        permission=ContainerSasPermissions(
            read=True, write=True, delete=True, list=True, create=True, add=True
        ),
        expiry=datetime.utcnow() + timedelta(hours=1),  # 1 hour expiry
    )
    return f"http://azurite1:{cluster.env_variables['AZURITE_PORT']}/devstoreaccount1/cont/?{sas_token}"


def test_create_table_connection_string(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"""
        CREATE TABLE test_create_table_conn_string (key UInt64, data String)
        Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_create_connection_string', 'CSV')
        """,
    )
    azure_query(node, "DROP TABLE IF EXISTS test_create_table_conn_string")


def test_create_table_account_string(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"CREATE TABLE test_create_table_account_url (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f"'cont', 'test_create_connection_string', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )
    azure_query(node, "DROP TABLE IF EXISTS test_create_table_account_url")


def test_simple_write_account_string(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_simple_write (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_simple_write.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )
    azure_query(node, "INSERT INTO test_simple_write VALUES (1, 'a')")
    print(get_azure_file_content("test_simple_write.csv", port))
    assert get_azure_file_content("test_simple_write.csv", port) == '1,"a"\n'
    azure_query(node, "DROP TABLE test_simple_write")


def test_simple_write_connection_string(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_simple_write_connection_string (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', "
        f"'cont', 'test_simple_write_c.csv', 'CSV')",
    )
    azure_query(node, "INSERT INTO test_simple_write_connection_string VALUES (1, 'a')")
    print(get_azure_file_content("test_simple_write_c.csv", port))
    assert get_azure_file_content("test_simple_write_c.csv", port) == '1,"a"\n'
    azure_query(node, "DROP TABLE test_simple_write_connection_string")


def test_simple_write_named_collection_1(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_simple_write_named_collection_1 (key UInt64, data String) Engine = AzureBlobStorage(azure_conf1, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}')",
    )
    azure_query(
        node, "INSERT INTO test_simple_write_named_collection_1 VALUES (1, 'a')"
    )
    print(get_azure_file_content("test_simple_write_named.csv", port))
    assert get_azure_file_content("test_simple_write_named.csv", port) == '1,"a"\n'
    azure_query(node, "DROP TABLE test_simple_write_named_collection_1")


def test_simple_write_named_collection_2(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_simple_write_named_collection_2 (key UInt64, data String) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', "
        f"container='cont', blob_path='test_simple_write_named_2.csv', format='CSV')",
    )
    azure_query(
        node, "INSERT INTO test_simple_write_named_collection_2 VALUES (1, 'a')"
    )
    print(get_azure_file_content("test_simple_write_named_2.csv", port))
    assert get_azure_file_content("test_simple_write_named_2.csv", port) == '1,"a"\n'
    azure_query(node, "DROP TABLE test_simple_write_named_collection_2")


def test_partition_by(cluster):
    node = cluster.instances["node"]
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    partition_by = "column3"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    filename = "test_{_partition_id}.csv"
    port = cluster.env_variables["AZURITE_PORT"]

    azure_query(
        node,
        f"CREATE TABLE test_partitioned_write ({table_format}) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', '{filename}', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV') "
        f"PARTITION BY {partition_by}",
    )
    azure_query(node, f"INSERT INTO test_partitioned_write VALUES {values}")

    assert "1,2,3\n" == get_azure_file_content("test_3.csv", port)
    assert "3,2,1\n" == get_azure_file_content("test_1.csv", port)
    assert "78,43,45\n" == get_azure_file_content("test_45.csv", port)
    azure_query(node, "DROP TABLE test_partitioned_write")


def test_partition_by_string_column(cluster):
    node = cluster.instances["node"]
    table_format = "col_num UInt32, col_str String"
    partition_by = "col_str"
    values = "(1, 'foo/bar'), (3, 'йцук'), (78, '你好')"
    filename = "test_{_partition_id}.csv"
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_partitioned_string_write ({table_format}) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', '{filename}', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV') "
        f"PARTITION BY {partition_by}",
    )
    azure_query(node, f"INSERT INTO test_partitioned_string_write VALUES {values}")

    assert '1,"foo/bar"\n' == get_azure_file_content("test_foo/bar.csv", port)
    assert '3,"йцук"\n' == get_azure_file_content("test_йцук.csv", port)
    assert '78,"你好"\n' == get_azure_file_content("test_你好.csv", port)
    azure_query(node, "DROP TABLE test_partitioned_string_write")


def test_partition_by_const_column(cluster):
    node = cluster.instances["node"]
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    partition_by = "'88'"
    values_csv = "1,2,3\n3,2,1\n78,43,45\n"
    filename = "test_{_partition_id}.csv"
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_partitioned_const_write ({table_format}) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', '{filename}', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')"
        f" PARTITION BY {partition_by}",
    )
    azure_query(node, f"INSERT INTO test_partitioned_const_write VALUES {values}")
    assert values_csv == get_azure_file_content("test_88.csv", port)
    azure_query(node, "DROP TABLE test_partitioned_const_write")


def test_truncate(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_truncate (key UInt64, data String) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='test_truncate.csv', format='CSV')",
    )
    azure_query(node, "INSERT INTO test_truncate VALUES (1, 'a')")
    assert get_azure_file_content("test_truncate.csv", port) == '1,"a"\n'
    azure_query(node, "TRUNCATE TABLE test_truncate")
    with pytest.raises(Exception):
        print(get_azure_file_content("test_truncate.csv", port))
    azure_query(node, "DROP TABLE test_truncate")


def test_simple_read_write(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"CREATE TABLE test_simple_read_write (key UInt64, data String) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='test_simple_read_write.csv', "
        f"format='CSV')",
    )

    azure_query(node, "INSERT INTO test_simple_read_write VALUES (1, 'a')")
    assert get_azure_file_content("test_simple_read_write.csv", port) == '1,"a"\n'
    print(azure_query(node, "SELECT * FROM test_simple_read_write"))
    assert azure_query(node, "SELECT * FROM test_simple_read_write") == "1\ta\n"
    azure_query(node, "DROP TABLE test_simple_read_write")


def test_create_new_files_on_insert(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"create table test_multiple_inserts(a Int32, b String) ENGINE = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='test_parquet', format='Parquet')",
    )
    azure_query(node, "truncate table test_multiple_inserts")
    azure_query(
        node,
        "insert into test_multiple_inserts select number, randomString(100) from numbers(10) settings azure_truncate_on_insert=1",
    )
    azure_query(
        node,
        "insert into test_multiple_inserts select number, randomString(100) from numbers(20) settings azure_create_new_file_on_insert=1",
    )
    azure_query(
        node,
        "insert into test_multiple_inserts select number, randomString(100) from numbers(30) settings azure_create_new_file_on_insert=1",
    )

    result = azure_query(node, "select count() from test_multiple_inserts")
    assert int(result) == 60

    azure_query(node, "drop table test_multiple_inserts")


def test_overwrite(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"create table test_overwrite(a Int32, b String) ENGINE = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='test_parquet_overwrite', format='Parquet')",
    )
    azure_query(node, "truncate table test_overwrite")

    azure_query(
        node,
        "insert into test_overwrite select number, randomString(100) from numbers(50) settings azure_truncate_on_insert=1",
    )
    node.query_and_get_error(
        "insert into test_overwrite select number, randomString(100) from numbers(100)"
    )
    azure_query(
        node,
        "insert into test_overwrite select number, randomString(100) from numbers(200) settings azure_truncate_on_insert=1",
    )

    result = azure_query(node, "select count() from test_overwrite")
    assert int(result) == 200
    azure_query(node, "DROP TABLE test_overwrite")


def test_insert_with_path_with_globs(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"create table test_insert_globs(a Int32, b String) ENGINE = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',  container='cont', blob_path='test_insert_with_globs*', format='Parquet')",
    )
    node.query_and_get_error(
        "insert into table function test_insert_globs SELECT number, randomString(100) FROM numbers(500)"
    )
    azure_query(node, "DROP TABLE test_insert_globs")


def test_put_get_with_globs(cluster):
    # type: (ClickHouseCluster) -> None
    unique_prefix = random.randint(1, 10000)
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    max_path = ""
    used_names = []
    for i in range(10):
        for j in range(10):
            path = "{}/{}_{}/{}.csv".format(
                unique_prefix, i, random.choice(["a", "b", "c", "d"]), j
            )
            max_path = max(path, max_path)
            values = f"({i},{j},{i + j})"

            used_names.append(f"test_put_{i}_{j}")

            azure_query(
                node,
                f"CREATE TABLE test_put_{i}_{j} ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
                f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='{path}', format='CSV')",
            )

            query = f"insert into test_put_{i}_{j} VALUES {values}"
            azure_query(node, query)

    azure_query(
        node,
        f"CREATE TABLE test_glob_select ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='{unique_prefix}/*_{{a,b,c,d}}/?.csv', format='CSV')",
    )
    query = "select sum(column1), sum(column2), sum(column3), min(_file), max(_path) from test_glob_select"
    assert azure_query(node, query).splitlines() == [
        "450\t450\t900\t0.csv\t{bucket}/{max_path}".format(
            bucket="cont", max_path=max_path
        )
    ]
    azure_query(node, "DROP TABLE test_glob_select")
    for name in used_names:
        azure_query(node, f"DROP TABLE {name}")


def test_azure_glob_scheherazade(cluster):
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    values = "(1, 1, 1)"
    # The glob pattern night_*/tale.csv is fully exercised across many distinct
    # directories with far fewer than the original 1001 files; the absolute
    # count only drives CPU cost (heavily amplified under coverage/sanitizers).
    nights = 101
    nights_per_job = max(1, nights // 30)
    jobs = []
    used_names = []
    for night in range(0, nights, nights_per_job):

        def add_tales(start, end):
            for i in range(start, end):
                path = "night_{}/tale.csv".format(i)
                unique_num = random.randint(1, 10000)
                used_names.append(f"test_scheherazade_{i}_{unique_num}")
                azure_query(
                    node,
                    f"CREATE TABLE test_scheherazade_{i}_{unique_num} ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
                    f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='{path}', format='CSV')",
                )
                query = (
                    f"insert into test_scheherazade_{i}_{unique_num} VALUES {values}"
                )
                azure_query(node, query)

        jobs.append(
            threading.Thread(
                target=add_tales, args=(night, min(night + nights_per_job, nights))
            )
        )
        jobs[-1].start()

    for job in jobs:
        job.join()

    azure_query(
        node,
        f"CREATE TABLE test_glob_select_scheherazade ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='night_*/tale.csv', format='CSV')",
    )
    query = "select count(), sum(column1), sum(column2), sum(column3) from test_glob_select_scheherazade"
    assert azure_query(node, query).splitlines() == [f"{nights}\t{nights}\t{nights}\t{nights}"]
    azure_query(node, "DROP TABLE test_glob_select_scheherazade")

    drop_jobs = []

    def drop_tales(names):
        for name in names:
            azure_query(node, f"DROP TABLE {name}")

    # SafeThread re-raises a worker's exception on join(); a raw threading.Thread
    # would swallow it, letting cleanup fail silently and leak the table.
    for start in range(0, len(used_names), nights_per_job):
        drop_jobs.append(
            SafeThread(
                target=functools.partial(
                    drop_tales, used_names[start : start + nights_per_job]
                )
            )
        )
        drop_jobs[-1].start()

    for job in drop_jobs:
        job.join()


@pytest.mark.parametrize(
    "extension,method",
    [pytest.param("bin", "gzip", id="bin"), pytest.param("gz", "auto", id="gz")],
)
def test_storage_azure_get_gzip(cluster, extension, method):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    filename = f"test_get_gzip.{extension}"
    name = f"test_get_gzip_{extension}"
    data = [
        "Sophia Intrieri,55",
        "Jack Taylor,71",
        "Christopher Silva,66",
        "Clifton Purser,35",
        "Richard Aceuedo,43",
        "Lisa Hensley,31",
        "Alice Wehrley,1",
        "Mary Farmer,47",
        "Samara Ramirez,19",
        "Shirley Lloyd,51",
        "Santos Cowger,0",
        "Richard Mundt,88",
        "Jerry Gonzalez,15",
        "Angela James,10",
        "Norman Ortega,33",
        "",
    ]
    azure_query(node, f"DROP TABLE IF EXISTS {name}")

    buf = io.BytesIO()
    compressed = gzip.GzipFile(fileobj=buf, mode="wb")
    compressed.write(("\n".join(data)).encode())
    compressed.close()
    put_azure_file_content(filename, port, buf.getvalue())

    azure_query(
        node,
        f"CREATE TABLE {name} (name String, id UInt32) ENGINE = AzureBlobStorage( azure_conf2,"
        f" storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path ='{filename}',"
        f"format='CSV', compression='{method}')",
    )

    assert azure_query(node, f"SELECT sum(id) FROM {name}").splitlines() == ["565"]
    azure_query(node, f"DROP TABLE {name}")


def test_schema_inference_no_globs(cluster):
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 String, column3 UInt32"
    azure_query(
        node,
        f"CREATE TABLE test_schema_inference_src ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='test_schema_inference_no_globs.csv', format='CSVWithNames')",
    )

    query = "insert into test_schema_inference_src SELECT number, toString(number), number * number FROM numbers(1000)"
    azure_query(node, query)

    azure_query(
        node,
        f"CREATE TABLE test_select_inference Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='test_schema_inference_no_globs.csv')",
    )

    print(node.query("SHOW CREATE TABLE test_select_inference"))

    query = "select sum(column1), sum(length(column2)), sum(column3), min(_file), max(_path) from test_select_inference"
    assert azure_query(node, query).splitlines() == [
        "499500\t2890\t332833500\ttest_schema_inference_no_globs.csv\tcont/test_schema_inference_no_globs.csv"
    ]
    azure_query(node, "DROP TABLE test_schema_inference_src")
    azure_query(node, "DROP TABLE test_select_inference")


def test_schema_inference_from_globs(cluster):
    node = cluster.instances["node"]
    unique_prefix = random.randint(1, 10000)
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    max_path = ""
    used_names = []
    for i in range(10):
        for j in range(10):
            path = "{}/{}_{}/{}.csv".format(
                unique_prefix, i, random.choice(["a", "b", "c", "d"]), j
            )
            max_path = max(path, max_path)
            values = f"({i},{j},{i + j})"
            used_names.append(f"test_schema_{i}_{j}")

            azure_query(
                node,
                f"CREATE TABLE test_schema_{i}_{j} ({table_format}) Engine = AzureBlobStorage(azure_conf2, "
                f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
                f"blob_path='{path}', format='CSVWithNames')",
            )

            query = f"insert into test_schema_{i}_{j} VALUES {values}"
            azure_query(node, query)

    azure_query(
        node,
        f"CREATE TABLE test_glob_select_inference Engine = AzureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', blob_path='{unique_prefix}/*_{{a,b,c,d}}/?.csv')",
    )

    print(node.query("SHOW CREATE TABLE test_glob_select_inference"))

    query = "select sum(column1), sum(column2), sum(column3), min(_file), max(_path) from test_glob_select_inference"
    assert azure_query(node, query).splitlines() == [
        "450\t450\t900\t0.csv\t{bucket}/{max_path}".format(
            bucket="cont", max_path=max_path
        )
    ]
    azure_query(node, "DROP TABLE test_glob_select_inference")
    for name in used_names:
        azure_query(node, f"DROP TABLE {name}")


def test_simple_write_account_string_table_function(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', "
        f"'cont', 'test_simple_write_tf.csv', 'devstoreaccount1', "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV', 'auto', 'key UInt64, data String')"
        f" VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write_tf.csv", port))
    assert get_azure_file_content("test_simple_write_tf.csv", port) == '1,"a"\n'


def test_simple_write_connection_string_table_function(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', "
        f"'cont', 'test_simple_write_connection_tf.csv', 'CSV', 'auto', 'key UInt64, data String') VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write_connection_tf.csv", port))
    assert (
        get_azure_file_content("test_simple_write_connection_tf.csv", port) == '1,"a"\n'
    )


def test_simple_write_named_collection_1_table_function(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf1, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}') VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write_named.csv", port))
    assert get_azure_file_content("test_simple_write_named.csv", port) == '1,"a"\n'

    azure_query(
        node,
        f"CREATE TABLE drop_table (key UInt64, data String) Engine = AzureBlobStorage(azure_conf1, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']};')",
    )

    azure_query(
        node,
        "DROP TABLE drop_table",
    )


def test_named_collection_hive_partitioning_partition_columns_in_data_file(cluster):
    node = cluster.instances["node"]
    cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"""INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2,
        storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',
        container='cont',
        blob_path='test_hive_partitioning_partition_columns_in_data_file',
        format=Parquet,
        partition_strategy = 'hive',
        partition_columns_in_data_file = 1)
        PARTITION BY (year, country)
        SELECT 1 as key, 2020 as year, 'USA' as country"""
    )

    azure_query(
        node,
        f"""INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2,
        storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',
        container='cont',
        blob_path='test_hive_partitioning_partition_columns_not_in_data_file',
        format=Parquet,
        partition_strategy = 'hive',
        partition_columns_in_data_file = 0) PARTITION BY (year, country)
        SELECT 1 as key, 2020 as year, 'USA' as country""",
    )

    assert azure_query(node,
        f"""SELECT num_columns FROM azureBlobStorage(
        azure_conf2,
        storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',
        container='cont',
        blob_path='test_hive_partitioning_partition_columns_in_data_file/**.parquet',
        format=ParquetMetadata)""") == "3\n"

    assert azure_query(node,
        f"""SELECT num_columns FROM azureBlobStorage(
        azure_conf2,
        storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',
        container='cont',
        blob_path='test_hive_partitioning_partition_columns_not_in_data_file/**.parquet',
        format=ParquetMetadata)""") == "1\n"


def test_simple_write_named_collection_2_table_function(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" container='cont', blob_path='test_simple_write_named_2_tf.csv', format='CSV', structure='key UInt64, data String') VALUES (1, 'a')",
        settings={"azure_truncate_on_insert": 1},
    )
    print(get_azure_file_content("test_simple_write_named_2_tf.csv", port))
    assert get_azure_file_content("test_simple_write_named_2_tf.csv", port) == '1,"a"\n'


def test_put_get_with_globs_tf(cluster):
    # type: (ClickHouseCluster) -> None
    unique_prefix = random.randint(1, 10000)
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    max_path = ""
    for i in range(10):
        for j in range(10):
            path = "{}/{}_{}/{}.csv".format(
                unique_prefix, i, random.choice(["a", "b", "c", "d"]), j
            )
            max_path = max(path, max_path)
            values = f"({i},{j},{i + j})"

            azure_query(
                node,
                f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
                f" container='cont', blob_path='{path}', format='CSV', compression='auto', structure='{table_format}') VALUES {values}",
                settings={"azure_truncate_on_insert": 1},
            )
    query = (
        f"select sum(column1), sum(column2), sum(column3), min(_file), max(_path) from azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{unique_prefix}/*_{{a,b,c,d}}/?.csv', format='CSV', structure='{table_format}')"
    )
    assert azure_query(node, query).splitlines() == [
        "450\t450\t900\t0.csv\t{bucket}/{max_path}".format(
            bucket="cont", max_path=max_path
        )
    ]


def test_glob_skips_directory_entries(cluster):
    node = cluster.instances["node"]
    prefix = f"directory_entries_{random.randint(1, 1000000)}"
    container_client = cluster.blob_service_client.get_container_client("cont")
    container_client.upload_blob(f"{prefix}/a.csv", b"1\n")
    container_client.upload_blob(f"{prefix}/empty.csv", b"")
    container_client.upload_blob(f"{prefix}/marked.csv", b"3\n", metadata={"hdi_isfolder": "true"})
    container_client.upload_blob(f"{prefix}/sub", b"", metadata={"hdi_isfolder": "true"})
    container_client.upload_blob(f"{prefix}/sub/b.csv", b"2\n")
    query = (
        f"SELECT _path FROM azureBlobStorage(azure_conf2, storage_account_url = "
        f"'{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container = 'cont', "
        f"blob_path = '{prefix}/**', format = 'One') ORDER BY _path"
    )
    assert azure_query(node, query, settings={"azure_skip_empty_files": 0}).splitlines() == [
        f"cont/{prefix}/a.csv", f"cont/{prefix}/empty.csv", f"cont/{prefix}/marked.csv", f"cont/{prefix}/sub/b.csv",
    ]


def test_schema_inference_no_globs_tf(cluster):
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 String, column3 UInt32"

    query = (
        f"insert into table function azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', "
        f"container='cont', blob_path='test_schema_inference_no_globs_tf.csv', format='CSVWithNames', structure='{table_format}') "
        f"SELECT number, toString(number), number * number FROM numbers(1000) SETTINGS azure_truncate_on_insert=1"
    )
    azure_query(node, query)

    query = (
        f"select sum(column1), sum(length(column2)), sum(column3), min(_file), max(_path) from azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='test_schema_inference_no_globs_tf.csv')"
    )
    assert azure_query(node, query).splitlines() == [
        "499500\t2890\t332833500\ttest_schema_inference_no_globs_tf.csv\tcont/test_schema_inference_no_globs_tf.csv"
    ]


def test_schema_inference_from_globs_tf(cluster):
    node = cluster.instances["node"]
    unique_prefix = random.randint(1, 10000)
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    max_path = ""

    for i in range(10):
        for j in range(10):
            path = "{}/{}_{}/{}.csv".format(
                unique_prefix, i, random.choice(["a", "b", "c", "d"]), j
            )
            max_path = max(path, max_path)
            values = f"({i},{j},{i + j})"

            query = (
                f"insert into table function azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', "
                f"container='cont', blob_path='{path}', format='CSVWithNames', structure='{table_format}') VALUES {values}"
            )
            azure_query(node, query, settings={"azure_truncate_on_insert": 1})

    query = (
        f"select sum(column1), sum(column2), sum(column3), min(_file), max(_path) from azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{unique_prefix}/*_{{a,b,c,d}}/?.csv')"
    )
    assert azure_query(node, query).splitlines() == [
        "450\t450\t900\t0.csv\t{bucket}/{max_path}".format(
            bucket="cont", max_path=max_path
        )
    ]


def test_partition_by_tf(cluster):
    node = cluster.instances["node"]
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    partition_by = "column3"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    filename = "test_partition_tf_{_partition_id}.csv"
    port = cluster.env_variables["AZURITE_PORT"]

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', "
        f"'cont', '{filename}', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', "
        f"'CSV', 'auto', '{table_format}') PARTITION BY {partition_by} VALUES {values}",
        settings={"azure_truncate_on_insert": 1},
    )

    assert "1,2,3\n" == get_azure_file_content("test_partition_tf_3.csv", port)
    assert "3,2,1\n" == get_azure_file_content("test_partition_tf_1.csv", port)
    assert "78,43,45\n" == get_azure_file_content("test_partition_tf_45.csv", port)


def test_filter_using_file(cluster):
    node = cluster.instances["node"]
    table_format = "column1 UInt32, column2 UInt32, column3 UInt32"
    partition_by = "column3"
    values = "(1, 2, 3), (3, 2, 1), (78, 43, 45)"
    filename = "test_partition_tf_{_partition_id}.csv"

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', 'cont', '{filename}', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV', 'auto', "
        f"'{table_format}') PARTITION BY {partition_by} VALUES {values}",
        settings={"azure_truncate_on_insert": 1},
    )

    query = (
        f"select count(*) from azureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',  'cont', 'test_partition_tf_*.csv', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV', 'auto', "
        f"'{table_format}') WHERE _file='test_partition_tf_3.csv'"
    )
    assert azure_query(node, query) == "1\n"


def test_read_subcolumns(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.tsv', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto',"
        f" 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)') select ((1, 2), 3) SETTINGS azure_truncate_on_insert=1",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.jsonl', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', "
        f"'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)') select ((1, 2), 3)",
    )

    res = node.query(
        f"select a.b.d, _path, a.b, _file, a.e from azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.tsv',"
        f" 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto',"
        f" 'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\tcont/test_subcolumns.tsv\t(1,2)\ttest_subcolumns.tsv\t3\n"

    res = node.query(
        f"select a.b.d, _path, a.b, _file, a.e from azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.jsonl',"
        f" 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', "
        f"'a Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "2\tcont/test_subcolumns.jsonl\t(1,2)\ttest_subcolumns.jsonl\t3\n"

    res = node.query(
        f"select x.b.d, _path, x.b, _file, x.e from azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.jsonl',"
        f" 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', "
        f"'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32)')"
    )

    assert res == "0\tcont/test_subcolumns.jsonl\t(0,0)\ttest_subcolumns.jsonl\t0\n"

    res = node.query(
        f"select x.b.d, _path, x.b, _file, x.e from azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumns.jsonl',"
        f" 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', "
        f"'x Tuple(b Tuple(c UInt32, d UInt32), e UInt32) default ((42, 42), 42)')"
    )

    assert res == "42\tcont/test_subcolumns.jsonl\t(42,42)\ttest_subcolumns.jsonl\t42\n"


def test_read_subcolumn_time(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumn_time.tsv', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto',"
        f" 'a UInt32') select (42) SETTINGS azure_truncate_on_insert=1",
    )

    res = node.query(
        f"select a, dateDiff('minute', _time, now()) < 59 from azureBlobStorage('{storage_account_url}', 'cont', 'test_subcolumn_time.tsv',"
        f" 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto',"
        f" 'a UInt32')"
    )

    assert res == "42\t1\n"


def test_read_from_not_existing_container(cluster):
    node = cluster.instances["node"]
    query = (
        f"select * from azureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',  'cont-not-exists', 'test_table.csv', "
        f"'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV', 'auto')"
    )
    expected_err_msg = "container does not exist"
    assert expected_err_msg in azure_query(node, query, expect_error=True)


def test_function_signatures(cluster):
    node = cluster.instances["node"]
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'column1 UInt32') VALUES (1),(2),(3)",
        settings={"azure_truncate_on_insert": 1},
    )

    # " - connection_string, container_name, blobpath\n"
    query_1 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv')"
    assert azure_query(node, query_1) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, structure \n"
    query_2 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'column1 UInt32')"
    assert azure_query(node, query_2) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format \n"
    query_3 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV')"
    assert azure_query(node, query_3) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression \n"
    query_4 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto')"
    assert azure_query(node, query_4) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression, structure \n"
    query_5 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto', 'column1 UInt32')"
    assert azure_query(node, query_5) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression, partition_strategy \n"
    query_6 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto', 'wildcard')"
    assert azure_query(node, query_6) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression, partition_strategy, structure \n"
    query_7 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto', 'wildcard', 'column1 UInt32')"
    assert azure_query(node, query_7) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression, partition_strategy, partition_columns_in_data_file \n"
    query_8 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto', 'wildcard', true)"
    assert azure_query(node, query_8) == "1\n2\n3\n"

    # " - connection_string, container_name, blobpath, format, compression, partition_strategy, partition_columns_in_data_file, structure \n"
    query_9 = f"select * from azureBlobStorage('{connection_string}',  'cont', 'test_signature.csv', 'CSV', 'auto', 'wildcard', true, 'column1 UInt32')"
    assert azure_query(node, query_9) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key\n"
    query_10 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}')"
    assert azure_query(node, query_10) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, structure\n"
    query_11 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'column1 UInt32')"
    assert azure_query(node, query_11) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format\n"
    query_12 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV')"
    assert azure_query(node, query_12) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression\n"
    query_13 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto')"
    assert azure_query(node, query_13) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, structure\n"
    query_14 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'column1 UInt32')"
    assert azure_query(node, query_14) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy\n"
    query_15 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'wildcard')"
    assert azure_query(node, query_15) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, structure\n"
    query_16 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'wildcard', 'column1 UInt32')"
    assert azure_query(node, query_16) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, partition_columns_in_data_file\n"
    query_17 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'wildcard', true)"
    assert azure_query(node, query_17) == "1\n2\n3\n"

    # " - storage_account_url, container_name, blobpath, account_name, account_key, format, compression, partition_strategy, partition_columns_in_data_file, structure\n"
    query_18 = f"select * from azureBlobStorage('{storage_account_url}',  'cont', 'test_signature.csv', '{account_name}', '{account_key}', 'CSV', 'auto', 'wildcard', true, 'column1 UInt32')"
    assert azure_query(node, query_18) == "1\n2\n3\n"


def check_profile_event_for_query(instance, file, profile_event, amount):
    instance.query("system flush logs")
    query_pattern = f"azureBlobStorage%{file}".replace("'", "\\'")
    res = int(
        instance.query(
            f"select ProfileEvents['{profile_event}'] from system.query_log where query like '%{query_pattern}%' and query not like '%ProfileEvents%' "
            f"and type = 'QueryFinish' order by query_start_time_microseconds desc limit 1"
        )
    )

    assert res == amount


def check_cache_misses(instance, file, amount=1):
    check_profile_event_for_query(instance, file, "SchemaInferenceCacheMisses", amount)


def check_cache_hits(instance, file, amount=1):
    check_profile_event_for_query(instance, file, "SchemaInferenceCacheHits", amount)


def check_cache_invalidations(instance, file, amount=1):
    check_profile_event_for_query(
        instance, file, "SchemaInferenceCacheInvalidations", amount
    )


def check_cache_evictions(instance, file, amount=1):
    check_profile_event_for_query(
        instance, file, "SchemaInferenceCacheEvictions", amount
    )


def check_cache_num_rows_hots(instance, file, amount=1):
    check_profile_event_for_query(
        instance, file, "SchemaInferenceCacheNumRowsHits", amount
    )


def run_describe_query(instance, file, connection_string):
    query = f"desc azureBlobStorage('{connection_string}', 'cont', '{file}')"
    azure_query(instance, query)


def run_count_query(instance, file, connection_string, drop_cache_on_retry=False):
    query = f"select count() from azureBlobStorage('{connection_string}', 'cont', '{file}', auto, auto, 'x UInt64')"
    if drop_cache_on_retry:
        return azure_query(
            node=instance,
            query=query,
            query_on_retry="system drop schema cache for azure",
        )

    return azure_query(instance, query)


def check_cache(instance, expected_files):
    sources = instance.query("select source from system.schema_inference_cache")
    assert sorted(map(lambda x: x.strip().split("/")[-1], sources.split())) == sorted(
        expected_files
    )


def test_union_schema_inference_mode(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference1.jsonl', '{account_name}', '{account_key}', 'JSONEachRow', 'auto', 'a UInt32') VALUES (1)",
        settings={"azure_truncate_on_insert": 1},
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference2.jsonl', '{account_name}', '{account_key}', 'JSONEachRow', 'auto', 'b UInt32') VALUES (2)",
        settings={"azure_truncate_on_insert": 1},
    )

    node.query("system drop schema cache for azure")

    result = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference*.jsonl', '{account_name}', '{account_key}', 'auto', 'auto', 'auto') settings schema_inference_mode='union', describe_compact_output=1 format TSV",
    )
    assert result == "a\tNullable(Int64)\nb\tNullable(Int64)\n"

    result = node.query(
        "select schema_inference_mode, splitByChar('/', source)[-1] as file, schema from system.schema_inference_cache where source like '%test_union_schema_inference%' order by file format TSV"
    )
    assert (
        result == "UNION\ttest_union_schema_inference1.jsonl\ta Nullable(Int64)\n"
        "UNION\ttest_union_schema_inference2.jsonl\tb Nullable(Int64)\n"
    )
    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference*.jsonl', '{account_name}', '{account_key}', 'auto', 'auto', 'auto') order by tuple(*) settings schema_inference_mode='union' format TSV",
    )
    assert result == "1\t\\N\n" "\\N\t2\n"
    node.query("system drop schema cache for hdfs")
    # The HDFS-scoped drop must not clear the Azure schema cache entries.
    result = node.query(
        "select count() from system.schema_inference_cache where storage = 'Azure' and source like '%test_union_schema_inference%'"
    )
    assert int(result) == 2
    result = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference2.jsonl', '{account_name}', '{account_key}', 'auto', 'auto', 'auto') settings schema_inference_mode='union', describe_compact_output=1 format TSV",
    )
    assert result == "b\tNullable(Int64)\n"

    result = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference*.jsonl', '{account_name}', '{account_key}', 'auto', 'auto', 'auto') settings schema_inference_mode='union', describe_compact_output=1 format TSV",
    )
    assert result == "a\tNullable(Int64)\n" "b\tNullable(Int64)\n"
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference3.jsonl', '{account_name}', '{account_key}', 'CSV', 'auto', 's String') VALUES ('Error')",
        settings={"azure_truncate_on_insert": 1},
    )

    error = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_union_schema_inference*.jsonl', '{account_name}', '{account_key}', 'auto', 'auto', 'auto') settings schema_inference_mode='union', describe_compact_output=1 format TSV",
        expect_error=True,
    )
    assert "CANNOT_EXTRACT_TABLE_STRUCTURE" in error


def test_schema_inference_cache(cluster):
    node = cluster.instances["node"]
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    node.query("system drop schema cache")
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache0.jsonl', '{account_name}', '{account_key}') "
        f"select * from numbers(100) SETTINGS azure_truncate_on_insert=1",
    )

    time.sleep(1)

    run_describe_query(node, "test_cache0.jsonl", connection_string)
    check_cache(node, ["test_cache0.jsonl"])
    check_cache_misses(node, "test_cache0.jsonl")

    run_describe_query(node, "test_cache0.jsonl", connection_string)
    check_cache_hits(node, "test_cache0.jsonl")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache0.jsonl', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )

    time.sleep(1)

    run_describe_query(node, "test_cache0.jsonl", connection_string)
    check_cache_invalidations(node, "test_cache0.jsonl")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache1.jsonl', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    run_describe_query(node, "test_cache1.jsonl", connection_string)
    check_cache(node, ["test_cache0.jsonl", "test_cache1.jsonl"])
    check_cache_misses(node, "test_cache1.jsonl")

    run_describe_query(node, "test_cache1.jsonl", connection_string)
    check_cache_hits(node, "test_cache1.jsonl")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache2.jsonl', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    run_describe_query(node, "test_cache2.jsonl", connection_string)
    check_cache(node, ["test_cache1.jsonl", "test_cache2.jsonl"])
    check_cache_misses(node, "test_cache2.jsonl")
    check_cache_evictions(node, "test_cache2.jsonl")

    run_describe_query(node, "test_cache2.jsonl", connection_string)
    check_cache_hits(node, "test_cache2.jsonl")

    run_describe_query(node, "test_cache1.jsonl", connection_string)
    check_cache_hits(node, "test_cache1.jsonl")

    run_describe_query(node, "test_cache0.jsonl", connection_string)
    check_cache(node, ["test_cache0.jsonl", "test_cache1.jsonl"])
    check_cache_misses(node, "test_cache0.jsonl")
    check_cache_evictions(node, "test_cache0.jsonl")

    run_describe_query(node, "test_cache2.jsonl", connection_string)
    check_cache(node, ["test_cache0.jsonl", "test_cache2.jsonl"])
    check_cache_misses(
        node,
        "test_cache2.jsonl",
    )
    check_cache_evictions(
        node,
        "test_cache2.jsonl",
    )

    run_describe_query(node, "test_cache2.jsonl", connection_string)

    check_cache_hits(
        node,
        "test_cache2.jsonl",
    )

    run_describe_query(node, "test_cache0.jsonl", connection_string)
    check_cache_hits(
        node,
        "test_cache0.jsonl",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache3.jsonl', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    files = "test_cache{0,1,2,3}.jsonl"
    run_describe_query(node, files, connection_string)
    check_cache_hits(node, files)

    node.query("system drop schema cache for azure")
    check_cache(node, [])

    run_describe_query(node, files, connection_string)
    check_cache_misses(node, files, 4)

    node.query("system drop schema cache")
    check_cache(node, [])

    run_describe_query(node, files, connection_string)
    check_cache_misses(node, files, 4)

    node.query("system drop schema cache")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache0.csv', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    res = run_count_query(node, "test_cache0.csv", connection_string)

    assert int(res) == 100

    check_cache(node, ["test_cache0.csv"])
    check_cache_misses(
        node,
        "test_cache0.csv",
    )

    res = run_count_query(node, "test_cache0.csv", connection_string)
    assert int(res) == 100

    check_cache_hits(
        node,
        "test_cache0.csv",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache0.csv', '{account_name}', '{account_key}') "
        f"select * from numbers(200) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    res = run_count_query(node, "test_cache0.csv", connection_string)

    assert int(res) == 200

    check_cache_invalidations(
        node,
        "test_cache0.csv",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache1.csv', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    res = run_count_query(node, "test_cache1.csv", connection_string)

    assert int(res) == 100
    check_cache(node, ["test_cache0.csv", "test_cache1.csv"])
    check_cache_misses(
        node,
        "test_cache1.csv",
    )

    res = run_count_query(node, "test_cache1.csv", connection_string)
    assert int(res) == 100
    check_cache_hits(
        node,
        "test_cache1.csv",
    )

    res = run_count_query(node, "test_cache{0,1}.csv", connection_string)
    assert int(res) == 300
    check_cache_hits(node, "test_cache{0,1}.csv", 2)

    node.query("system drop schema cache for azure")
    check_cache(node, [])

    res = run_count_query(node, "test_cache{0,1}.csv", connection_string, True)
    assert int(res) == 300
    check_cache_misses(node, "test_cache{0,1}.csv", 2)

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_cache.parquet', '{account_name}', '{account_key}') "
        f"select * from numbers(100) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    res = azure_query(
        node,
        f"select count() from azureBlobStorage('{connection_string}', 'cont', 'test_cache.parquet')",
    )
    assert int(res) == 100
    check_cache_misses(node, "test_cache.parquet")
    check_cache_hits(node, "test_cache.parquet")
    check_cache_num_rows_hots(node, "test_cache.parquet")


def test_filtering_by_file_or_path(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}','cont', 'test_filter1.tsv', 'devstoreaccount1',  "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 1 SETTINGS azure_truncate_on_insert=1",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}','cont', 'test_filter2.tsv', 'devstoreaccount1',  "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 2 SETTINGS azure_truncate_on_insert=1",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_filter3.tsv', 'devstoreaccount1', "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 3 SETTINGS azure_truncate_on_insert=1",
    )

    node.query(
        f"select count() from azureBlobStorage('{storage_account_url}', 'cont', 'test_filter*.tsv', 'devstoreaccount1', "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') "
        f"where _file = 'test_filter1.tsv'"
    )

    node.query("SYSTEM FLUSH LOGS")

    result = node.query(
        "SELECT ProfileEvents['EngineFileLikeReadFiles'] FROM system.query_log WHERE query ilike '%select%azure%test_filter%' AND type='QueryFinish' ORDER BY event_time_microseconds DESC LIMIT 1"
    )

    assert int(result) == 1


def test_size_virtual_column(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}','cont', 'test_size_virtual_column1.tsv', 'devstoreaccount1',  "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 1 SETTINGS azure_truncate_on_insert=1",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}','cont', 'test_size_virtual_column2.tsv', 'devstoreaccount1',  "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 11 SETTINGS azure_truncate_on_insert=1",
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_size_virtual_column3.tsv', 'devstoreaccount1', "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') select 111 SETTINGS azure_truncate_on_insert=1",
    )

    result = azure_query(
        node,
        f"select _file, _size from azureBlobStorage('{storage_account_url}', 'cont', 'test_size_virtual_column*.tsv', 'devstoreaccount1', "
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'auto', 'auto', 'x UInt64') "
        f"order by _file",
    )

    assert (
        result
        == "test_size_virtual_column1.tsv\t2\ntest_size_virtual_column2.tsv\t3\ntest_size_virtual_column3.tsv\t4\n"
    )


def test_format_detection(cluster):
    node = cluster.instances["node"]
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    port = cluster.env_variables["AZURITE_PORT"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    account_key_pattern = re.compile("AccountKey=.*?(;|$)")
    masked_azure_conn_string = re.sub(
        account_key_pattern, "AccountKey=[HIDDEN]\\1", connection_string
    )

    put_azure_file_content("test_format_detection0", port, b"")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', 'JSONEachRow', 'auto', 'x UInt64, y String') select number as x, 'str_' || toString(number) from numbers(10)",
    )

    expected_desc_result = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', 'JSONEachRow', 'auto', 'auto')",
    )

    desc_result = azure_query(
        node,
        f"desc azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}')",
    )

    assert expected_desc_result == desc_result

    expected_result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', 'JSONEachRow', 'auto', 'x UInt64, y String')",
    )

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}')",
    )

    assert result == expected_result

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', auto, auto, 'x UInt64, y String')",
    )

    assert result == expected_result

    node.query("system drop schema cache for hdfs")
    # The HDFS-scoped drop must not clear the Azure schema cache entries.
    result = node.query(
        "select count() from system.schema_inference_cache where storage = 'Azure' and source like '%test_format_detection%'"
    )
    assert int(result) > 0

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection{{0,1}}', '{account_name}', '{account_key}')",
    )

    assert result == expected_result

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection{{0,1}}', '{account_name}', '{account_key}')",
    )

    assert result == expected_result

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection{{0,1}}', '{account_name}', '{account_key}')",
    )

    assert result == expected_result

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{connection_string}', 'cont', 'test_format_detection1')",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{masked_azure_conn_string}\\', \\'cont\\', \\'test_format_detection1\\', \\'JSON\\')\n"
    )

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{connection_string}', 'cont', 'test_format_detection1', auto)",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{masked_azure_conn_string}\\', \\'cont\\', \\'test_format_detection1\\', \\'JSON\\')\n"
    )

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{connection_string}', 'cont', 'test_format_detection1', auto, 'none')",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{masked_azure_conn_string}\\', \\'cont\\', \\'test_format_detection1\\', \\'JSON\\', \\'none\\')\n"
    )

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}')",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{storage_account_url}\\', \\'cont\\', \\'test_format_detection1\\', \\'{account_name}\\', \\'[HIDDEN]\\', \\'JSON\\')\n"
    )

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', auto)",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{storage_account_url}\\', \\'cont\\', \\'test_format_detection1\\', \\'{account_name}\\', \\'[HIDDEN]\\', \\'JSON\\')\n"
    )

    azure_query(
        node,
        f"create or replace table test_format_detection engine=AzureBlobStorage('{storage_account_url}', 'cont', 'test_format_detection1', '{account_name}', '{account_key}', auto, 'none')",
    )
    result = azure_query(
        node,
        "show create table test_format_detection",
    )
    assert (
        result
        == f"CREATE TABLE default.test_format_detection\\n(\\n    `x` Nullable(Int64),\\n    `y` Nullable(String)\\n)\\nENGINE = AzureBlobStorage(\\'{storage_account_url}\\', \\'cont\\', \\'test_format_detection1\\', \\'{account_name}\\', \\'[HIDDEN]\\', \\'JSON\\', \\'none\\')\n"
    )
    azure_query(
        node,
        "DROP TABLE test_format_detection",
    )


def test_write_to_globbed_partitioned_path(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    error = azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_data_*_{{_partition_id}}', '{account_name}', '{account_key}', 'CSV', 'auto', 'x UInt64') partition by 42 select 42 SETTINGS azure_truncate_on_insert=1",
        expect_error="true",
    )

    assert "DATABASE_ACCESS_DENIED" in error


def test_parallel_read(cluster):
    node = cluster.instances["node"]
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_parallel_read.parquet', '{account_name}', '{account_key}') "
        f"select * from numbers(10000) settings azure_truncate_on_insert=1",
    )
    time.sleep(1)

    res = azure_query(
        node,
        f"select count() from azureBlobStorage('{connection_string}', 'cont', 'test_parallel_read.parquet') settings remote_filesystem_read_method='read'",
    )
    assert int(res) == 10000
    assert_logs_contain_with_retry(node, "AzureBlobStorage readBigAt read bytes")


def test_respect_object_existence_on_partitioned_write(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write42.csv', '{account_name}', '{account_key}') select 42 settings azure_truncate_on_insert=1",
    )

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write42.csv', '{account_name}', '{account_key}')",
    )

    assert int(result) == 42

    error = azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write{{_partition_id}}.csv', '{account_name}', '{account_key}') partition by 42 select 42 settings azure_truncate_on_insert=0",
        expect_error="true",
    )

    assert "BAD_ARGUMENTS" in error

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write{{_partition_id}}.csv', '{account_name}', '{account_key}') partition by 42 select 43 settings azure_truncate_on_insert=1",
    )

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write42.csv', '{account_name}', '{account_key}')",
    )

    assert int(result) == 43

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write{{_partition_id}}.csv', '{account_name}', '{account_key}') partition by 42 select 44 settings azure_truncate_on_insert=0, azure_create_new_file_on_insert=1",
    )

    result = azure_query(
        node,
        f"select * from azureBlobStorage('{storage_account_url}', 'cont', 'test_partitioned_write42.1.csv', '{account_name}', '{account_key}')",
    )

    assert int(result) == 44


def test_insert_create_new_file(cluster):
    node = cluster.instances["node"]
    storage_account_url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    account_name = "devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_create_new_file.csv', '{account_name}', '{account_key}', 'a UInt64') VALUES (1)",
        settings={
            "azure_truncate_on_insert": False,
            "azure_create_new_file_on_insert": True,
        },
    )

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{storage_account_url}', 'cont', 'test_create_new_file.csv', '{account_name}', '{account_key}', 'a UInt64') VALUES (2)",
        settings={
            "azure_truncate_on_insert": False,
            "azure_create_new_file_on_insert": True,
        },
    )

    res = azure_query(
        node,
        f"SELECT _file, * FROM azureBlobStorage('{storage_account_url}', 'cont', 'test_create_new_file*', '{account_name}', '{account_key}', 'a UInt64') ORDER BY a",
    )

    assert TSV(res) == TSV(
        "test_create_new_file.csv\t1\ntest_create_new_file.1.csv\t2\n"
    )


def test_hive_partitioning_with_one_parameter(cluster):
    # type: (ClickHouseCluster) -> None
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 String, column2 String"
    values = "('Elizabeth', 'Gordon')"
    path = "a/column1=Elizabeth/sample.csv"

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" container='cont', blob_path='{path}', format='CSVWithNames', compression='auto', structure='{table_format}') VALUES {values}",
        settings={
            "azure_truncate_on_insert": 1,
            "use_hive_partitioning": 0,
        },
    )

    query = (
        f"SELECT column2, _file, _path, column1 FROM azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{path}', format='CSVWithNames', structure='{table_format}')"
    )
    assert azure_query(
        node, query, settings={"use_hive_partitioning": 1}
    ).splitlines() == [
        "Gordon\tsample.csv\t{bucket}/{max_path}\tElizabeth".format(
            bucket="cont", max_path=path
        )
    ]

    query = (
        f"SELECT column2 FROM azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{path}', format='CSVWithNames', structure='{table_format}');"
    )
    assert azure_query(
        node, query, settings={"use_hive_partitioning": 1}
    ).splitlines() == ["Gordon"]


def test_hive_partitioning_with_all_parameters(cluster):
    # type: (ClickHouseCluster) -> None
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 String, column2 String"
    values_1 = "('Elizabeth', 'Gordon')"
    values_2 = "('Emilia', 'Gregor')"
    path = "a/column1=Elizabeth/column2=Gordon/sample.csv"

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" container='cont', blob_path='{path}', format='CSVWithNames', compression='auto', structure='{table_format}') VALUES {values_1}, {values_2}",
        settings={
            "azure_truncate_on_insert": 1,
            "use_hive_partitioning": 0,
        },
    )

    query = (
        f"SELECT column1, column2, _file, _path FROM azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{path}', format='CSVWithNames', structure='{table_format}');"
    )

    pattern = r"DB::Exception: A hive partitioned file can't contain only partition columns"

    with pytest.raises(Exception, match=pattern):
        azure_query(node, query, settings={"use_hive_partitioning": 1})


def test_hive_partitioning_without_setting(cluster):
    # type: (ClickHouseCluster) -> None
    node = cluster.instances["node"]  # type: ClickHouseInstance
    table_format = "column1 String, column2 String"
    values_1 = "('Elizabeth', 'Gordon')"
    values_2 = "('Emilia', 'Gregor')"
    path = "a/column1=Elizabeth/column2=Gordon/column3=Gordon/sample.csv"

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf2, storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" container='cont', blob_path='{path}', format='CSVWithNames', compression='auto', structure='{table_format}') VALUES {values_1}, {values_2}",
        settings={
            "azure_truncate_on_insert": 1,
            "use_hive_partitioning": 0,
        },
    )

    query = (
        f"SELECT column1, column2, _file, _path, column3 FROM azureBlobStorage(azure_conf2, "
        f"storage_account_url = '{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}', container='cont', "
        f"blob_path='{path}', format='CSVWithNames', structure='{table_format}');"
    )
    pattern = re.compile(
        r"DB::Exception: Unknown expression identifier .*In scope.*", re.DOTALL
    )

    with pytest.raises(Exception, match=pattern):
        azure_query(node, query, settings={"use_hive_partitioning": 0})


def test_sas_token(cluster):
    node = cluster.instances["node"]
    sas_token = generate_sas_token(cluster)
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage('{sas_token}', '', 'test-sas-token.csv') SELECT 'foo'",
        settings={
            "azure_truncate_on_insert": 1,
        },
    )
    content = azure_query(
        node, f"SELECT * FROM azureBlobStorage('{sas_token}', '', 'test-sas-token.csv')"
    )
    assert content.splitlines() == ["foo"]


def test_hive_partition_strategy(cluster):
    node = cluster.instances["node"]

    azure_query(
        node,
        f"create table test_hive_partition_strategy (year UInt16, country String, counter UInt8)"
        f"engine=AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f"'cont', 'test_hive_partition_strategy',"
        f"'devstoreaccount1',"
        f"'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==',"
        f"'Parquet', 'auto', 'hive') PARTITION BY (year, country)",
    )

    azure_query(node, "insert into table test_hive_partition_strategy values (2020, 'Brazil', 1), (2021, 'Russia', 2), (2021, 'Russia', 3);")

    res = azure_query(node, "select distinct on (counter) replaceRegexpAll(_path, '/[0-9]+\\.parquet', '/<snowflakeid>.parquet') AS _path, counter from test_hive_partition_strategy order by counter;")

    assert "cont/test_hive_partition_strategy/year=2020/country=Brazil/<snowflakeid>.parquet\t1\ncont/test_hive_partition_strategy/year=2021/country=Russia/<snowflakeid>.parquet\t2\ncont/test_hive_partition_strategy/year=2021/country=Russia/<snowflakeid>.parquet\t3\n" == res

    azure_query(node, "DROP TABLE IF EXISTS test_hive_partition_strategy")


def test_blob_storage_log(cluster):
    node = cluster.instances["node"]

    azure_query(
        node,
        f"CREATE TABLE test_blob_storage_log (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_blob_storage_log.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )

    query_id = "blob_storage_log_test_" + str(random.randint(1, 1000000))
    azure_query(
        node,
        "INSERT INTO test_blob_storage_log VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        settings={"query_id": query_id},
    )

    node.query("SYSTEM FLUSH LOGS")

    blob_storage_log = node.query("SELECT * FROM system.blob_storage_log")

    result = node.query(
        f"""SELECT
            countIf(event_type == 'Upload'),
            countIf(remote_path == 'test_blob_storage_log.csv'),
            countIf(bucket == 'cont'),
            countIf(error == ''),
            count()
        FROM system.blob_storage_log WHERE query_id = '{query_id}'"""
    )
    r = result.strip().split("\t")
    assert int(r[0]) >= 1, blob_storage_log  # At least one Upload event
    assert int(r[1]) >= 1, blob_storage_log  # Remote path matches
    assert int(r[2]) >= 1, blob_storage_log  # Bucket (container) matches
    assert int(r[3]) >= 1, blob_storage_log  # At least one successful operation
    assert int(r[4]) >= 1, blob_storage_log  # At least one log entry

    azure_query(node, "DROP TABLE test_blob_storage_log")


def test_blob_storage_log_multipart(cluster):
    node = cluster.instances["node"]

    azure_query(
        node,
        f"CREATE TABLE test_blob_storage_log_multipart (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_blob_storage_log_multipart.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )

    query_id = "blob_storage_log_multipart_" + str(random.randint(1, 1000000))
    # Insert enough data to trigger multipart upload
    azure_query(
        node,
        "INSERT INTO test_blob_storage_log_multipart SELECT number, randomString(100) FROM numbers(10000)",
        settings={
            "query_id": query_id,
            "azure_max_single_part_upload_size": 100,  # Force multipart upload
        },
    )

    node.query("SYSTEM FLUSH LOGS")

    blob_storage_log = node.query("SELECT * FROM system.blob_storage_log")

    result = node.query(
        f"""SELECT
            countIf(event_type == 'MultiPartUploadWrite'),
            countIf(event_type == 'MultiPartUploadComplete'),
            countIf(bucket == 'cont'),
            count()
        FROM system.blob_storage_log WHERE query_id = '{query_id}'"""
    )
    r = result.strip().split("\t")
    assert int(r[0]) >= 1, blob_storage_log  # At least one MultiPartUploadWrite event
    assert int(r[1]) >= 1, blob_storage_log  # At least one MultiPartUploadComplete event
    assert int(r[2]) >= 1, blob_storage_log  # Bucket (container) matches
    assert int(r[3]) >= 1, blob_storage_log  # At least one log entry

    azure_query(node, "DROP TABLE test_blob_storage_log_multipart")


def test_reject_zero_max_blocks_in_multipart_upload(cluster):
    node = cluster.instances["node"]

    error = node.query_and_get_error(
        "SELECT 1",
        settings={"azure_max_blocks_in_multipart_upload": 0},
    )
    assert "BAD_ARGUMENTS" in error, error
    assert "A setting's value has to be greater than 0" in error, error


def test_reject_zero_min_upload_part_size(cluster):
    # Regression test for https://github.com/ClickHouse/ClickHouse/issues/81282:
    # azure_min_upload_part_size = 0 used to reach BufferAllocationPolicy and trigger
    # the internal `second_size > 0` assertion on write.
    node = cluster.instances["node"]
    azure_query(
        node,
        f"CREATE TABLE test_reject_zero_min_upload (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_reject_zero_min_upload.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )

    error = node.query_and_get_error(
        "INSERT INTO test_reject_zero_min_upload VALUES (1, 'a')",
        settings={
            "azure_min_upload_part_size": 0,
            "azure_max_upload_part_size": 100,
            "azure_strict_upload_part_size": 100,
        },
    )
    assert "INVALID_SETTING_VALUE" in error, error
    assert "azure_min_upload_part_size" in error, error

    azure_query(node, "DROP TABLE test_reject_zero_min_upload")


def test_reject_strict_upload_part_size_above_max(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        f"CREATE TABLE test_reject_strict_upload_part_size (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_reject_strict_upload_part_size.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )

    error = node.query_and_get_error(
        "INSERT INTO test_reject_strict_upload_part_size VALUES (1, 'a')",
        settings={
            "azure_max_upload_part_size": 100,
            "azure_strict_upload_part_size": 101,
        },
    )
    assert "INVALID_SETTING_VALUE" in error, error
    assert "azure_strict_upload_part_size" in error, error

    azure_query(node, "DROP TABLE test_reject_strict_upload_part_size")


def test_max_blocks_in_multipart_upload_is_enforced(cluster):
    # azure_max_blocks_in_multipart_upload must be honored by the blob multipart writer:
    # a write that needs more blocks than allowed fails instead of silently exceeding the limit.
    node = cluster.instances["node"]
    azure_query(
        node,
        f"CREATE TABLE test_max_blocks_enforced (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_max_blocks_enforced.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )

    error = node.query_and_get_error(
        "INSERT INTO test_max_blocks_enforced SELECT number, repeat('a', 100) FROM numbers(100)",
        settings={
            "azure_max_blocks_in_multipart_upload": 2,
            "azure_strict_upload_part_size": 100,
            "azure_max_single_part_upload_size": 100,
        },
    )
    assert "INVALID_CONFIG_PARAMETER" in error, error
    assert "max_blocks_in_multipart_upload" in error, error

    # The same write succeeds when the limit accommodates the number of blocks.
    azure_query(
        node,
        "INSERT INTO test_max_blocks_enforced SELECT number, repeat('a', 100) FROM numbers(100)",
        settings={
            "azure_strict_upload_part_size": 100,
            "azure_max_single_part_upload_size": 100,
        },
    )
    assert (
        azure_query(node, "SELECT count() FROM test_max_blocks_enforced").strip()
        == "100"
    )

    azure_query(node, "DROP TABLE test_max_blocks_enforced")


def test_invalid_upload_settings_do_not_affect_reads(cluster):
    # The multipart upload settings are consumed by the blob multipart writer
    # (`WriteBufferFromAzureBlobStorage`) only, so they must be validated there and not where
    # the settings are resolved (`getRequestSettings`). The latter runs before the backend is
    # chosen and is shared with the ADLS Gen2 / OneLake (`*.fabric.microsoft.com`) endpoints,
    # whose writes route to `WriteBufferFromAzureDataLakeStorage` and never consult multipart
    # sizing - and with read-only queries, which never upload anything at all.
    node = cluster.instances["node"]
    azure_query(
        node,
        f"CREATE TABLE test_reads_with_invalid_upload_settings (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']}',"
        f" 'cont', 'test_reads_with_invalid_upload_settings.csv', 'devstoreaccount1', 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', 'CSV')",
    )
    azure_query(
        node, "INSERT INTO test_reads_with_invalid_upload_settings VALUES (1, 'a')"
    )

    invalid_upload_settings = {
        "azure_min_upload_part_size": 0,
        "azure_upload_part_size_multiply_factor": 0,
    }
    assert (
        azure_query(
            node,
            "SELECT count() FROM test_reads_with_invalid_upload_settings",
            settings=invalid_upload_settings,
        ).strip()
        == "1"
    )

    azure_query(node, "DROP TABLE test_reads_with_invalid_upload_settings")


def test_server_credentials_on_reload(cluster):
    # At startup a stored table whose definition now resolves to the server's own identity is loaded with a client
    # that has no credentials (`s3_load_table_anonymously_if_credentials_restricted`), so the server starts and
    # the table cannot use that identity. `UNDROP` cannot cover it: a table without local data is removed at once on
    # `DROP`. A dynamic disk created with the opt-in records it in its definition and keeps the server's identity.
    node = cluster.instances["node"]
    url = cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"]
    key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

    node.query("DROP TABLE IF EXISTS test_server_credentials_reload SYNC")
    node.query("DROP TABLE IF EXISTS test_server_credentials_function_reload SYNC")
    node.query("DROP TABLE IF EXISTS test_server_credentials_disk_reload SYNC")
    node.query("DROP TABLE IF EXISTS test_server_credentials_include_disk_reload SYNC")
    node.query("DROP TABLE IF EXISTS system.test_server_credentials_system_disk_reload SYNC")
    node.query("DROP NAMED COLLECTION IF EXISTS azure_server_credentials_reload")
    node.query(
        f"CREATE NAMED COLLECTION azure_server_credentials_reload AS storage_account_url = '{url}', container = 'cont',"
        f" blob_path = 'test_server_credentials_reload.csv', account_name = 'devstoreaccount1', account_key = '{key}'"
    )
    azure_query(
        node,
        "CREATE TABLE test_server_credentials_reload (x UInt8)"
        " ENGINE = AzureBlobStorage(azure_server_credentials_reload, format = 'CSV')",
    )
    azure_query(node, "INSERT INTO test_server_credentials_reload VALUES (7)")
    assert azure_query(node, "SELECT * FROM test_server_credentials_reload").strip() == "7"

    # The same as a table function. Its load must not check or create the container, which is private.
    azure_query(
        node,
        "CREATE TABLE test_server_credentials_function_reload (x UInt8)"
        " AS azureBlobStorage(azure_server_credentials_reload, format = 'CSV', structure = 'x UInt8')",
    )
    assert azure_query(node, "SELECT * FROM test_server_credentials_function_reload").strip() == "7"

    # Without the account key the stored definition resolves to the server's own identity.
    node.query("ALTER NAMED COLLECTION azure_server_credentials_reload DELETE account_name, account_key")

    # The disk uses the server's own identity; these settings keep it from contacting Azurite, which cannot verify it.
    node.query(
        f"CREATE TABLE test_server_credentials_disk_reload (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        f" SETTINGS disk = disk(type = azure_blob_storage, storage_account_url = '{url}', container_name = 'cont',"
        f" readonly = 1, container_already_exists = 1, skip_access_check = 1)",
        settings={"s3_allow_server_credentials_in_user_queries": 1},
    )
    assert "_azure_server_credentials_allowed" in node.query(
        "SHOW CREATE TABLE test_server_credentials_disk_reload"
    )

    # The same when the endpoint comes from `include`, which is resolved after the marker is written.
    node.query(
        "CREATE TABLE test_server_credentials_include_disk_reload (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        " SETTINGS disk = disk(type = azure_blob_storage, include = 'azure_server_identity', container_name = 'cont',"
        " readonly = 1, container_already_exists = 1, skip_access_check = 1)",
        settings={"s3_allow_server_credentials_in_user_queries": 1, "dynamic_disk_allow_include": 1},
    )
    assert "_azure_server_credentials_allowed" in node.query(
        "SHOW CREATE TABLE test_server_credentials_include_disk_reload"
    )

    # A `system` table disk needs no opt-in with `s3_allow_server_credentials_for_system_table_disks`, and the same
    # definition outside `system` is still refused, although the disk is already created.
    system_disk = (
        f"disk(type = azure_blob_storage, storage_account_url = '{url}', container_name = 'cont',"
        f" readonly = 1, container_already_exists = 1, skip_access_check = 1)"
    )
    node.query(
        "CREATE TABLE system.test_server_credentials_system_disk_reload (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        f" SETTINGS disk = {system_disk}"
    )
    assert "ACCESS_DENIED" in node.query_and_get_error(
        "CREATE TABLE test_server_credentials_user_disk (x UInt8) ENGINE = MergeTree ORDER BY tuple()"
        f" SETTINGS disk = {system_disk}"
    )

    node.restart_clickhouse()

    assert node.query("EXISTS TABLE test_server_credentials_reload").strip() == "1"
    assert node.contains_in_log("Loading this table with an Azure client that has no credentials")
    node.query_and_get_error(
        "SELECT * FROM test_server_credentials_reload", settings={"azure_sdk_max_retries": 0}
    )

    error = node.query_and_get_error(
        "SELECT * FROM test_server_credentials_function_reload", settings={"azure_sdk_max_retries": 0}
    )
    assert "ACCESS_DENIED" not in error and "ASYNC_LOAD_WAIT_FAILED" not in error, error
    node.query("DROP TABLE test_server_credentials_function_reload SYNC")

    assert node.query("EXISTS TABLE test_server_credentials_disk_reload").strip() == "1"
    assert node.query("EXISTS TABLE test_server_credentials_include_disk_reload").strip() == "1"
    assert node.query("EXISTS TABLE system.test_server_credentials_system_disk_reload").strip() == "1"
    assert not node.contains_in_log("Loading the dynamic Azure disk")

    node.query("DROP TABLE test_server_credentials_reload SYNC")
    node.query("DROP TABLE test_server_credentials_disk_reload SYNC")
    node.query("DROP TABLE test_server_credentials_include_disk_reload SYNC")
    node.query("DROP TABLE system.test_server_credentials_system_disk_reload SYNC")
    node.query("DROP NAMED COLLECTION azure_server_credentials_reload")


def test_read_blob_version(cluster):
    # With the `version_id` argument, a read returns that version of a blob: its data, its size and its schema.
    # The mock serves a deleted blob: it has two previous versions and no current one, so a request finds
    # the data only if it names a version with `versionid`.
    node = cluster.instances["node"]
    port = 18086
    start_mock_servers(
        cluster,
        os.path.join(os.path.dirname(__file__), "mocks"),
        [("blob_versions_mock.py", "node", str(port))],
    )
    url = f"http://127.0.0.1:{port}/devstoreaccount1"
    account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    old_version = "2026-11-20T10:00:00.0000001Z"
    new_version = "2026-11-20T10:00:01.0000002Z"

    def blob(version_id=None, structure="x UInt64", path="data.csv"):
        structure = f", '{structure}'" if structure else ""
        version_id = f", version_id = '{version_id}'" if version_id else ""
        return (
            f"azureBlobStorage('{url}', 'cont', '{path}', 'devstoreaccount1', '{account_key}', "
            f"'CSV', 'auto'{structure}{version_id})"
        )

    assert "1\n2\n3\n" == azure_query(node, f"SELECT * FROM {blob(old_version)} ORDER BY x")
    assert "9\n" == azure_query(node, f"SELECT * FROM {blob(new_version)}")
    assert "6\n" == azure_query(node, f"SELECT DISTINCT _size FROM {blob(old_version)}")
    assert "c1\tNullable(Int64)\n" == azure_query(
        node, f"DESCRIBE TABLE {blob(old_version, structure=None)}", settings={"describe_compact_output": 1}
    )

    # The same with a named collection.
    assert "9\n" == azure_query(
        node,
        f"SELECT * FROM azureBlobStorage(azure_conf2, storage_account_url = '{url}', container = 'cont', "
        f"blob_path = 'data.csv', format = 'CSV', structure = 'x UInt64', version_id = '{new_version}')",
    )

    # The blob has no current version.
    azure_query(node, f"SELECT * FROM {blob()}", expect_error=True)
    # A version that does not exist.
    azure_query(node, f"SELECT * FROM {blob('2026-11-20T10:00:02.0000003Z')}", expect_error=True)
    # A version belongs to a single blob, so every read that lists blobs is rejected: a path with globs,
    # and hive partitioning, which reads the path as a directory.
    assert "cannot be used with a path that lists blobs" in azure_query(
        node, f"SELECT * FROM {blob(old_version, path='*.csv')}", expect_error=True
    )
    assert "cannot be used with a path that lists blobs" in azure_query(
        node,
        f"CREATE TABLE test_read_blob_version_hive (year UInt16, key UInt64) "
        f"ENGINE = AzureBlobStorage(azure_conf2, storage_account_url = '{url}', container = 'cont', "
        f"blob_path = 'hive_root', format = 'Parquet', partition_strategy = 'hive', version_id = '{old_version}') "
        f"PARTITION BY year",
        expect_error=True,
    )
    # A data lake table has many files.
    assert "cannot be used with a data lake table" in azure_query(
        node,
        f"SELECT * FROM icebergAzure('{url}', 'cont', 'iceberg/', 'devstoreaccount1', '{account_key}', "
        f"version_id = '{old_version}')",
        expect_error=True,
    )
    # A version can only be read.
    assert "a version of a blob can only be read" in azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION {blob(old_version, path='new.csv')} VALUES (1)",
        expect_error=True,
    )


def get_azure_blob_metadata(filename, port):
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
        f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
    )
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    blob_client = blob_service_client.get_container_client("cont").get_blob_client(filename)
    return dict(blob_client.get_blob_properties().metadata)


def test_write_named_collection_metadata(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    expected = {"cluster_name": "test_cluster", "shard_id": "1"}

    azure_query(
        node,
        f"CREATE TABLE test_write_named_collection_metadata (key UInt64, data String) "
        f"Engine = AzureBlobStorage(azure_conf_metadata, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}')",
    )

    azure_query(
        node,
        "INSERT INTO test_write_named_collection_metadata VALUES (1, 'a')",
        settings={"azure_truncate_on_insert": 1},
    )
    assert get_azure_file_content("test_write_metadata.csv", port) == '1,"a"\n'
    assert get_azure_blob_metadata("test_write_metadata.csv", port) == expected

    azure_query(
        node,
        "INSERT INTO test_write_named_collection_metadata SELECT number, randomString(100) FROM numbers(10000)",
        settings={"azure_truncate_on_insert": 1, "azure_max_single_part_upload_size": 100},
    )
    assert get_azure_blob_metadata("test_write_metadata.csv", port) == expected

    azure_query(node, "DROP TABLE test_write_named_collection_metadata")

    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf_container, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}', "
        f"blob_path = 'test_write_metadata_sql.csv', "
        f"structure = 'key UInt64', `metadata.shard_id` = '7', `metadata.Env` = 'prod') VALUES (1)",
        settings={"azure_truncate_on_insert": 1},
    )
    assert get_azure_blob_metadata("test_write_metadata_sql.csv", port) == {
        "shard_id": "7",
        "env": "prod",
    }


def test_named_collection_invalid_metadata_name(cluster):
    node = cluster.instances["node"]
    error = azure_query(
        node,
        f"CREATE TABLE test_invalid_metadata_name (key UInt64) "
        f"Engine = AzureBlobStorage(azure_conf_bad_metadata, "
        f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}')",
        expect_error=True,
    )
    assert "Invalid Azure blob metadata name" in error, error

    for override, message in [
        ("`metadata.tier` = 'v\\r\\nx-ms-access-tier: Archive'", "Invalid value of Azure blob metadata"),
        ("`metadata.tier` = ''", "Invalid value of Azure blob metadata"),
        ("`metadata.tier` = 'a', `metadata.Tier` = 'b'", "Duplicate Azure blob metadata name"),
    ]:
        error = azure_query(
            node,
            f"INSERT INTO TABLE FUNCTION azureBlobStorage(azure_conf_container, "
            f"connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}', "
            f"blob_path = 'test_bad_metadata.csv', structure = 'key UInt64', {override}) VALUES (1)",
            expect_error=True,
        )
        assert message in error and "BAD_ARGUMENTS" in error, error
