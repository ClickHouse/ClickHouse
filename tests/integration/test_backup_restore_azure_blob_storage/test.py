#!/usr/bin/env python3

import datetime
import io
import os
import re
import time
import uuid

import pytest
from azure.storage.blob import (
    AccountSasPermissions,
    BlobServiceClient,
    ResourceTypes,
    generate_account_sas,
)

from helpers.cluster import ClickHouseCluster


def generate_cluster_def(port):
    # Per-worker suffix so parallel xdist workers don't race on the generated file.
    worker_id = os.environ.get("PYTEST_XDIST_WORKER", "")
    suffix = f"_{worker_id}" if worker_id else ""
    path = os.path.join(
        os.path.dirname(os.path.realpath(__file__)),
        f"./_gen/named_collections{suffix}.xml",
    )
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(
            f"""<clickhouse>
    <named_collections>
        <azure_conf1>
            <connection_string>DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:{port}/devstoreaccount1;</connection_string>
            <container>cont</container>
            <format>CSV</format>
        </azure_conf1>
        <azure_conf2>
            <storage_account_url>http://azurite1:{port}/devstoreaccount1</storage_account_url>
            <container>cont</container>
            <format>CSV</format>
            <account_name>devstoreaccount1</account_name>
            <account_key>Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==</account_key>
        </azure_conf2>
    </named_collections>
    <keeper_map_path_prefix>/test_backup_restore_azure_blob_storage</keeper_map_path_prefix>
    <storage_configuration>
        <disks>
            <blob_storage_disk>
                <type>azure_blob_storage</type>
                <storage_account_url>http://azurite1:{port}/devstoreaccount1</storage_account_url>
                <container_name>cont</container_name>
                <skip_access_check>false</skip_access_check>
                <account_name>devstoreaccount1</account_name>
                <account_key>Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==</account_key>
                <max_single_part_upload_size>100000</max_single_part_upload_size>
                <min_upload_part_size>100000</min_upload_part_size>
                <max_single_download_retries>10</max_single_download_retries>
                <max_single_read_retries>10</max_single_read_retries>
                <persistent_removal_log>true</persistent_removal_log>
            </blob_storage_disk>
            <hdd>
                <type>local</type>
                <path>/</path>
            </hdd>
        </disks>
        <policies>
            <blob_storage_policy>
                <volumes>
                    <main>
                        <disk>blob_storage_disk</disk>
                    </main>
                    <external>
                        <disk>hdd</disk>
                    </external>
                </volumes>
            </blob_storage_policy>
        </policies>
    </storage_configuration>
</clickhouse>
"""
        )
    return path


def generate_cluster_def_legacy_native_copy(port):
    # Legacy-form disk (`<type>azure_blob_storage</type>`) with native copy enabled, sharing the
    # backup target's connection string so both resolve to the same endpoint key.
    # Per-worker suffix so parallel xdist workers don't race on the generated file.
    worker_id = os.environ.get("PYTEST_XDIST_WORKER", "")
    suffix = f"_{worker_id}" if worker_id else ""
    path = os.path.join(
        os.path.dirname(os.path.realpath(__file__)),
        f"./_gen/legacy_native_copy{suffix}.xml",
    )
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(
            f"""<clickhouse>
    <storage_configuration>
        <disks>
            <blob_storage_disk_legacy_native_copy>
                <type>azure_blob_storage</type>
                <connection_string>DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:{port}/devstoreaccount1;</connection_string>
                <container_name>cont</container_name>
                <skip_access_check>false</skip_access_check>
                <use_native_copy>true</use_native_copy>
                <persistent_removal_log>true</persistent_removal_log>
            </blob_storage_disk_legacy_native_copy>
        </disks>
        <policies>
            <blob_storage_policy_legacy_native_copy>
                <volumes>
                    <main>
                        <disk>blob_storage_disk_legacy_native_copy</disk>
                    </main>
                </volumes>
            </blob_storage_policy_legacy_native_copy>
        </policies>
    </storage_configuration>
</clickhouse>
"""
        )
    return path


def generate_cluster_def_native_copy(port):
    # Dedicated node with an Azure disk that enables native copy, used to test config reload.
    # The disk uses the same connection string as the backup target: the per-endpoint settings
    # map is keyed by the raw endpoint string, so both must use the identical form to match.
    worker_id = os.environ.get("PYTEST_XDIST_WORKER", "")
    suffix = f"_{worker_id}" if worker_id else ""
    path = os.path.join(
        os.path.dirname(os.path.realpath(__file__)),
        f"./_gen/native_copy{suffix}.xml",
    )
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(
            f"""<clickhouse>
    <storage_configuration>
        <disks>
            <blob_storage_disk_native_copy>
                <metadata_type>local</metadata_type>
                <type>object_storage</type>
                <object_storage_type>azure_blob_storage</object_storage_type>
                <connection_string>DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:{port}/devstoreaccount1;</connection_string>
                <container_name>cont</container_name>
                <skip_access_check>false</skip_access_check>
                <use_native_copy>true</use_native_copy>
                <persistent_removal_log>true</persistent_removal_log>
            </blob_storage_disk_native_copy>
        </disks>
        <policies>
            <blob_storage_policy_native_copy>
                <volumes>
                    <main>
                        <disk>blob_storage_disk_native_copy</disk>
                    </main>
                </volumes>
            </blob_storage_policy_native_copy>
        </policies>
    </storage_configuration>
</clickhouse>
"""
        )
    return path


@pytest.fixture(scope="module")
def cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        port = cluster.azurite_port
        path = generate_cluster_def(port)
        cluster.add_instance(
            "node",
            main_configs=[path],
            user_configs=["configs/users.xml"],
            with_azurite=True,
            with_zookeeper=True,
        )
        cluster.add_instance(
            "node_legacy_native_copy",
            main_configs=[generate_cluster_def_legacy_native_copy(port)],
            with_azurite=True,
            # Otherwise database-metadata copies also bump AzureCopyObject.
            with_remote_database_disk=False,
        )
        cluster.add_instance(
            "node_native_copy",
            main_configs=[generate_cluster_def_native_copy(port)],
            with_azurite=True,
            # Otherwise database-metadata copies also bump AzureCopyObject.
            with_remote_database_disk=False,
        )
        cluster.start()

        yield cluster
    finally:
        cluster.shutdown()


backup_id_counter = 0


def new_backup_name():
    global backup_id_counter
    backup_id_counter += 1
    return f"backup{backup_id_counter}"


def azure_query(
    node, query, expect_error=False, try_num=10, settings={}, query_on_retry=None
):
    for i in range(try_num):
        try:
            if expect_error:
                return node.query_and_get_error(query, settings=settings)
            else:
                return node.query(query, settings=settings)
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


def get_azure_blob_names(port, name_starts_with):
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
        f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
        f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
    )
    blob_service_client = BlobServiceClient.from_connection_string(
        str(connection_string)
    )
    container_client = blob_service_client.get_container_client("cont")
    return {
        blob.get("name")
        for blob in container_client.list_blobs(name_starts_with=name_starts_with)
    }


def test_backup_restore(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(node, "DROP TABLE IF EXISTS test_simple_write_connection_string")
    azure_query(
        node,
        f"CREATE TABLE test_simple_write_connection_string (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_simple_write_c.csv', 'CSV')",
    )
    azure_query(
        node,
        "INSERT INTO test_simple_write_connection_string SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write_c.csv", port))
    assert get_azure_file_content("test_simple_write_c.csv", port) == '1,"a"\n'

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_simple_write_connection_string TO {backup_destination}",
    )
    print(get_azure_file_content(f"{backup_name}/.backup", port))
    azure_query(
        node, "DROP TABLE IF EXISTS test_simple_write_connection_string_restored"
    )
    azure_query(
        node,
        f"RESTORE TABLE test_simple_write_connection_string AS test_simple_write_connection_string_restored FROM {backup_destination};",
    )
    assert (
        azure_query(node, "SELECT * from test_simple_write_connection_string_restored")
        == "1\ta\n"
    )


def test_backup_restore_diff_container(cluster):
    node = cluster.instances["node"]
    cluster.env_variables["AZURITE_PORT"]
    azure_query(node, "DROP TABLE IF EXISTS test_simple_write_connection_string_cont1")
    azure_query(
        node,
        f"CREATE TABLE test_simple_write_connection_string_cont1 (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_simple_write_c_cont1.csv', 'CSV')",
    )
    azure_query(
        node,
        "INSERT INTO test_simple_write_connection_string_cont1 SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')",
    )
    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont1', '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_simple_write_connection_string_cont1 TO {backup_destination}",
    )
    azure_query(
        node, "DROP TABLE IF EXISTS test_simple_write_connection_string_restored_cont1"
    )
    azure_query(
        node,
        f"RESTORE TABLE test_simple_write_connection_string_cont1 AS test_simple_write_connection_string_restored_cont1 FROM {backup_destination};",
    )
    assert (
        azure_query(
            node, "SELECT * from test_simple_write_connection_string_restored_cont1"
        )
        == "1\ta\n"
    )


def test_backup_restore_with_named_collection_azure_conf1(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(node, "DROP TABLE IF EXISTS test_write_connection_string")
    azure_query(
        node,
        f"CREATE TABLE test_write_connection_string (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_simple_write.csv', 'CSV')",
    )
    azure_query(
        node,
        "INSERT INTO test_write_connection_string SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write.csv", port))
    assert get_azure_file_content("test_simple_write.csv", port) == '1,"a"\n'

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage(azure_conf1, '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_write_connection_string TO {backup_destination}",
    )
    print(get_azure_file_content(f"{backup_name}/.backup", port))
    azure_query(node, "DROP TABLE IF EXISTS test_write_connection_string_restored")
    azure_query(
        node,
        f"RESTORE TABLE test_write_connection_string AS test_write_connection_string_restored FROM {backup_destination};",
    )
    assert (
        azure_query(node, "SELECT * from test_write_connection_string_restored")
        == "1\ta\n"
    )


def test_backup_restore_with_named_collection_azure_conf2(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(node, "DROP TABLE IF EXISTS test_write_connection_string_2")
    azure_query(
        node,
        f"CREATE TABLE test_write_connection_string_2 (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_simple_write_2.csv', 'CSV')",
    )
    azure_query(
        node,
        "INSERT INTO test_write_connection_string_2 SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')",
    )
    print(get_azure_file_content("test_simple_write_2.csv", port))
    assert get_azure_file_content("test_simple_write_2.csv", port) == '1,"a"\n'

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage(azure_conf2, '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_write_connection_string_2 TO {backup_destination}",
    )
    print(get_azure_file_content(f"{backup_name}/.backup", port))
    azure_query(node, "DROP TABLE IF EXISTS test_write_connection_string_restored_2")
    azure_query(
        node,
        f"RESTORE TABLE test_write_connection_string_2 AS test_write_connection_string_restored_2 FROM {backup_destination};",
    )
    assert (
        azure_query(node, "SELECT * from test_write_connection_string_restored_2")
        == "1\ta\n"
    )


def test_backup_restore_with_sql_named_collection_azure(cluster):
    """Test backup using a named collection created via SQL (not XML config)."""
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]

    # Create a named collection via SQL
    azure_query(
        node,
        f"""
        CREATE NAMED COLLECTION IF NOT EXISTS sql_azure_backup_collection AS
            connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}',
            container = 'cont'
        """,
    )

    try:
        azure_query(node, "DROP TABLE IF EXISTS test_sql_nc_backup")
        azure_query(
            node,
            f"CREATE TABLE test_sql_nc_backup (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_sql_nc_backup.csv', 'CSV')",
        )
        azure_query(
            node,
            "INSERT INTO test_sql_nc_backup SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')",
        )

        backup_name = new_backup_name()
        backup_destination = f"AzureBlobStorage(sql_azure_backup_collection, '{backup_name}')"
        azure_query(
            node,
            f"BACKUP TABLE test_sql_nc_backup TO {backup_destination}",
        )
        print(get_azure_file_content(f"{backup_name}/.backup", port))
        azure_query(node, "DROP TABLE IF EXISTS test_sql_nc_backup_restored")
        azure_query(
            node,
            f"RESTORE TABLE test_sql_nc_backup AS test_sql_nc_backup_restored FROM {backup_destination};",
        )
        assert (
            azure_query(node, "SELECT * from test_sql_nc_backup_restored") == "1\ta\n"
        )
    finally:
        azure_query(node, "DROP NAMED COLLECTION IF EXISTS sql_azure_backup_collection")


def test_backup_restore_with_sql_named_collection_azure_with_overrides(cluster):
    """Test backup using a SQL named collection with key-value overrides."""
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]

    # Create a named collection via SQL with placeholder blob_path
    azure_query(
        node,
        f"""
        CREATE NAMED COLLECTION IF NOT EXISTS sql_azure_backup_override AS
            connection_string = '{cluster.env_variables['AZURITE_CONNECTION_STRING']}',
            container = 'cont',
            blob_path = 'placeholder'
        """,
    )

    try:
        azure_query(node, "DROP TABLE IF EXISTS test_sql_nc_override_backup")
        azure_query(
            node,
            f"CREATE TABLE test_sql_nc_override_backup (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_sql_nc_override.csv', 'CSV')",
        )
        azure_query(
            node,
            "INSERT INTO test_sql_nc_override_backup SETTINGS azure_truncate_on_insert = 1 VALUES (2, 'b')",
        )

        backup_name = new_backup_name()
        # Override the blob_path via key-value argument
        backup_destination = f"AzureBlobStorage(sql_azure_backup_override, blob_path='{backup_name}')"
        azure_query(
            node,
            f"BACKUP TABLE test_sql_nc_override_backup TO {backup_destination}",
        )
        print(get_azure_file_content(f"{backup_name}/.backup", port))
        azure_query(node, "DROP TABLE IF EXISTS test_sql_nc_override_restored")
        azure_query(
            node,
            f"RESTORE TABLE test_sql_nc_override_backup AS test_sql_nc_override_restored FROM {backup_destination};",
        )
        assert (
            azure_query(node, "SELECT * from test_sql_nc_override_restored") == "2\tb\n"
        )
    finally:
        azure_query(node, "DROP NAMED COLLECTION IF EXISTS sql_azure_backup_override")


def test_backup_restore_on_merge_tree(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        """
        DROP TABLE IF EXISTS test_simple_merge_tree;
        CREATE TABLE test_simple_merge_tree(key UInt64, data String) Engine = MergeTree() ORDER BY tuple() SETTINGS storage_policy='blob_storage_policy'
        """,
    )
    azure_query(node, "INSERT INTO test_simple_merge_tree VALUES (1, 'a')")

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_simple_merge_tree TO {backup_destination}",
    )
    azure_query(node, "DROP TABLE IF EXISTS test_simple_merge_tree_restored")
    azure_query(
        node,
        f"RESTORE TABLE test_simple_merge_tree AS test_simple_merge_tree_restored FROM {backup_destination};",
    )
    assert (
        azure_query(node, "SELECT * from test_simple_merge_tree_restored") == "1\ta\n"
    )
    azure_query(node, "DROP TABLE test_simple_merge_tree")
    azure_query(node, "DROP TABLE test_simple_merge_tree_restored")


@pytest.mark.parametrize("max_single_part_upload_size", [32 * 1024 * 1024, 1])
def test_incremental_backup_restore_on_log(cluster, max_single_part_upload_size):
    # A `Log` table grows by appending, so an incremental backup writes only the tail of each data
    # file, i.e. `base_size` is non-zero. The first parameter keeps the data files below
    # `max_single_part_upload_size` so they take the single-part upload path, the second forces the
    # multipart path.
    node = cluster.instances["node"]
    azure_query(node, "DROP TABLE IF EXISTS test_incremental_log")
    azure_query(
        node,
        "CREATE TABLE test_incremental_log (key UInt64, data String) Engine = Log",
    )
    azure_query(
        node,
        "INSERT INTO test_incremental_log VALUES (1, 'aaa'), (2, 'bbb'), (3, 'ccc')",
    )

    base_backup_name = new_backup_name()
    base_backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{base_backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_incremental_log TO {base_backup_destination}",
        settings={"azure_max_single_part_upload_size": max_single_part_upload_size},
    )

    azure_query(
        node,
        "INSERT INTO test_incremental_log VALUES (4, 'ddd'), (5, 'eee'), (6, 'fff')",
    )

    incremental_backup_name = new_backup_name()
    incremental_backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{incremental_backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test_incremental_log TO {incremental_backup_destination} SETTINGS base_backup = {base_backup_destination}",
        settings={"azure_max_single_part_upload_size": max_single_part_upload_size},
    )

    azure_query(node, "DROP TABLE IF EXISTS test_incremental_log_restored")
    azure_query(
        node,
        f"RESTORE TABLE test_incremental_log AS test_incremental_log_restored FROM {incremental_backup_destination}",
    )

    assert azure_query(
        node, "SELECT * FROM test_incremental_log_restored ORDER BY key"
    ) == azure_query(node, "SELECT * FROM test_incremental_log ORDER BY key")

    azure_query(node, "DROP TABLE test_incremental_log")
    azure_query(node, "DROP TABLE test_incremental_log_restored")


def test_incremental_backup_restore_on_log_with_native_copy(cluster):
    # An incremental backup of an append-only file writes only its tail, i.e. `base_size` is non-zero
    # and the writer uploads a range of the source file. On this node `allow_azure_native_copy` is on
    # and the table lives on an Azure disk, so the range is read from Azure and written back to Azure:
    # the restored table must be the same as from a local disk, and the setting must not make the
    # writer store the whole blob where only the tail belongs.
    #
    # A `Log` table backs its data files with `BackupEntryFromAppendOnlyFile`, and `BackupImpl` hands
    # only immutable-file entries to `copyFileFromDisk`, so this backup goes through `copyDataToFile`,
    # i.e. the ranged buffered upload. The whole-object guard in
    # `BackupWriterAzureBlobStorage::copyFileFromDisk` is not reached here: no backup entry that can
    # have a partial range is dispatched to it today.
    #
    # `allow_checksums_from_remote_paths = 0` is what makes a non-zero `base_size` possible at all: an
    # Azure disk hands out random blob paths, so by default the checksum of a file comes from its
    # remote path and no prefix checksum can be computed, which leaves `base_size` at 0. The table is
    # truncated and refilled by one `INSERT` that writes the same blocks: `max_block_size = 1` keeps
    # every row in its own compressed block, so the first block stays byte-identical to the one the
    # base backup holds and the prefix of the data file matches.
    node = cluster.instances["node_native_copy"]
    one_row_per_block = {
        "max_block_size": 1,
        "min_insert_block_size_rows": 0,
        "min_insert_block_size_bytes": 0,
    }
    azure_query(node, "DROP TABLE IF EXISTS test_native_copy_incremental_log SYNC")
    azure_query(
        node,
        "CREATE TABLE test_native_copy_incremental_log (key UInt64, data String) Engine = Log "
        "SETTINGS storage_policy='blob_storage_policy_native_copy'",
    )
    azure_query(
        node,
        "INSERT INTO test_native_copy_incremental_log SELECT number, 'aaa' FROM numbers(1)",
        settings=one_row_per_block,
    )

    base_backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}')"
    azure_query(
        node,
        f"BACKUP TABLE test_native_copy_incremental_log TO {base_backup_destination} "
        f"SETTINGS allow_checksums_from_remote_paths = 0",
    )

    azure_query(node, "TRUNCATE TABLE test_native_copy_incremental_log")
    azure_query(
        node,
        "INSERT INTO test_native_copy_incremental_log SELECT number, 'aaa' FROM numbers(2)",
        settings=one_row_per_block,
    )

    incremental_backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}')"
    azure_query(
        node,
        f"BACKUP TABLE test_native_copy_incremental_log TO {incremental_backup_destination} "
        f"SETTINGS base_backup = {base_backup_destination}, allow_checksums_from_remote_paths = 0",
    )

    azure_query(
        node, "DROP TABLE IF EXISTS test_native_copy_incremental_log_restored SYNC"
    )
    azure_query(
        node,
        f"RESTORE TABLE test_native_copy_incremental_log AS test_native_copy_incremental_log_restored "
        f"FROM {incremental_backup_destination}",
    )

    assert (
        azure_query(
            node,
            "SELECT key, data FROM test_native_copy_incremental_log_restored ORDER BY key",
        )
        == "0\taaa\n1\taaa\n"
    )

    azure_query(node, "DROP TABLE test_native_copy_incremental_log")
    azure_query(node, "DROP TABLE test_native_copy_incremental_log_restored")


def test_backup_restore_keeper_map_reference_copy(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    backup_name = new_backup_name()
    database_name = f"keeper_map_azure_copy_{backup_name}"
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{backup_name}')"

    azure_query(node, f"DROP DATABASE IF EXISTS {database_name} SYNC")
    try:
        azure_query(node, f"CREATE DATABASE {database_name}")
        azure_query(
            node,
            f"CREATE TABLE {database_name}.keeper1 (key UInt64, value String) Engine=KeeperMap('/{database_name}/shared') PRIMARY KEY key",
        )
        azure_query(
            node,
            f"CREATE TABLE {database_name}.keeper2 (key UInt64, value String) Engine=KeeperMap('/{database_name}/shared') PRIMARY KEY key",
        )
        azure_query(
            node,
            f"INSERT INTO {database_name}.keeper1 SELECT number, 'test' || toString(number) FROM numbers(5)",
        )

        expected_result = "".join(f"{i}\ttest{i}\n" for i in range(5))
        assert (
            azure_query(
                node, f"SELECT key, value FROM {database_name}.keeper2 ORDER BY key"
            )
            == expected_result
        )

        azure_query(
            node,
            f"BACKUP DATABASE {database_name} TO {backup_destination} SETTINGS deduplicate_files = 0",
        )

        expected_blobs = {
            f"{backup_name}/data/{database_name}/keeper1/data.bin",
            f"{backup_name}/data/{database_name}/keeper2/data.bin",
        }
        blob_names = get_azure_blob_names(
            port, f"{backup_name}/data/{database_name}/"
        )
        assert expected_blobs <= blob_names
        assert not get_azure_blob_names(port, f"data/{database_name}/")

        azure_query(node, f"DROP DATABASE {database_name} SYNC")
        azure_query(node, f"RESTORE DATABASE {database_name} FROM {backup_destination}")
        assert (
            azure_query(
                node, f"SELECT key, value FROM {database_name}.keeper1 ORDER BY key"
            )
            == expected_result
        )
        assert (
            azure_query(
                node, f"SELECT key, value FROM {database_name}.keeper2 ORDER BY key"
            )
            == expected_result
        )
    finally:
        azure_query(node, f"DROP DATABASE IF EXISTS {database_name} SYNC")


def test_backup_restore_correct_block_ids(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        """
        DROP TABLE IF EXISTS test_simple_merge_tree;
        -- Pin the default codec to `LZ4` for the whole part: the test splits `data.bin` into fixed-size
        -- upload blocks and asserts a minimum block count, so the compressed part size must not depend on
        -- the server default codec. This is a compact part, so `data.bin` is the combined stream of all
        -- columns; pinning only a per-column `CODEC` would leave the `key` column on the server default
        -- (`ZSTD(3)`), which compresses it smaller and drops the block count below the threshold.
        CREATE TABLE test_simple_merge_tree(key UInt64, data String)
        Engine = MergeTree()
        ORDER BY tuple()
        -- min_bytes_for_full_part_storage = 0: the test inspects the `data.bin` blob of the backup, and on
        -- object storage a small part is in packed storage by default, with no separate `data.bin`.
        SETTINGS storage_policy='blob_storage_policy', serialization_info_version = 'basic', default_compression_codec = 'LZ4', min_bytes_for_full_part_storage = 0""",
    )
    data_query = "SELECT number, repeat('a', 100) FROM numbers(1000)"
    azure_query(
        node,
        f"INSERT INTO test_simple_merge_tree {data_query}",
    )

    for min_upload_size, max_upload_size, max_blocks, expected_block_size in [
        (42, 100, 1000, 42),
        (42, 52, 86, 52),
    ]:
        data_path = f"{new_backup_name()}_{max_blocks}"

        backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{data_path}')"
        azure_query(
            node,
            f"""
            SET azure_max_single_part_upload_size = 1;
            SET azure_min_upload_part_size = {min_upload_size};
            SET azure_max_upload_part_size = {max_upload_size};
            SET azure_max_blocks_in_multipart_upload = {max_blocks};
            BACKUP TABLE test_simple_merge_tree TO {backup_destination} SETTINGS allow_azure_native_copy = 0;
            """,
        )

        port = cluster.azurite_port
        connection_string = (
            f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
            f"AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
            f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
        )
        container_name = "cont"
        blob_service_client = BlobServiceClient.from_connection_string(
            connection_string
        )
        container_client = blob_service_client.get_container_client(container_name)
        blobs = container_client.list_blobs()

        data_blob = (
            f"{data_path}/data/default/test_simple_merge_tree/all_1_1_0/data.bin"
        )
        found = False
        for blob in blobs:
            if data_blob == blob.get("name"):
                found = True
                break
        assert found

        blob_client = blob_service_client.get_blob_client(
            blob=data_blob, container=container_name
        )

        blocks_num = len(blob_client.get_block_list()[0])
        assert blocks_num > 50

        count = 0
        for block in blob_client.get_block_list()[0]:
            count += 1
            if count < blocks_num:
                assert block.get("size") == expected_block_size
            else:
                assert block.get("size") < expected_block_size

        azure_query(
            node, f"DROP TABLE IF EXISTS test_simple_merge_tree_restored_{max_blocks}"
        )
        azure_query(
            node,
            f"RESTORE TABLE test_simple_merge_tree AS test_simple_merge_tree_restored_{max_blocks} FROM {backup_destination};",
        )
        assert azure_query(
            node,
            f"SELECT * from test_simple_merge_tree_restored_{max_blocks} ORDER BY key",
        ) == node.query(data_query)


def test_backup_restore_with_checksum_data_file_name(cluster):
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    azure_query(node, "DROP TABLE IF EXISTS test")
    azure_query(
        node,
        f"CREATE TABLE test (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_simple_write_c.csv', 'CSV')",
    )
    azure_query(
        node, "INSERT INTO test SETTINGS azure_truncate_on_insert = 1 VALUES (1, 'a')"
    )

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test TO {backup_destination} SETTINGS data_file_name_generator='checksum'",
    )
    print(get_azure_file_content(f"{backup_name}/.backup", port))
    azure_query(node, "DROP TABLE IF EXISTS test_restored")
    azure_query(
        node,
        f"RESTORE TABLE test AS test_restored FROM {backup_destination};",
    )
    assert azure_query(node, "SELECT * from test_restored") == "1\ta\n"


def test_backup_restore_on_merge_tree_with_checksum_data_file_name(cluster):
    node = cluster.instances["node"]
    azure_query(
        node,
        """
        DROP TABLE IF EXISTS test;
        CREATE TABLE test(key UInt64, data String) Engine = MergeTree() ORDER BY tuple() SETTINGS storage_policy='blob_storage_policy'
        """,
    )
    azure_query(node, "INSERT INTO test VALUES (1, 'a')")

    backup_name = new_backup_name()
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{backup_name}')"
    azure_query(
        node,
        f"BACKUP TABLE test TO {backup_destination} SETTINGS data_file_name_generator='checksum'",
    )
    azure_query(node, "DROP TABLE IF EXISTS test_restored")
    azure_query(
        node,
        f"RESTORE TABLE test AS test_restored FROM {backup_destination};",
    )
    assert azure_query(node, "SELECT * from test_restored") == "1\ta\n"
    azure_query(node, "DROP TABLE test")
    azure_query(node, "DROP TABLE test_restored")


def test_backup_zip_not_supported(cluster):
    # Zip backups require seeking, which makes each read a separate HTTP request
    # on object storage. They must be rejected early with a clear error (issue #53483).
    node = cluster.instances["node"]
    azure_query(node, "DROP TABLE IF EXISTS test_zip_not_supported")
    azure_query(
        node,
        f"CREATE TABLE test_zip_not_supported (key UInt64, data String) Engine = AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', 'test_zip_not_supported.csv', 'CSV')",
    )
    azure_query(node, "INSERT INTO test_zip_not_supported VALUES (1, 'a')")
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}.zip')"
    error = azure_query(
        node,
        f"BACKUP TABLE test_zip_not_supported TO {backup_destination}",
        expect_error=True,
    )
    assert (
        "Zip archive format is not supported for AzureBlobStorage backups" in error
    ), error
    azure_query(node, "DROP TABLE test_zip_not_supported")


def get_profile_event_count(node, event):
    return int(
        azure_query(
            node, f"SELECT sum(value) FROM system.events WHERE event = '{event}'"
        ).strip()
    )


def test_backup_legacy_disk_endpoint_settings_loaded(cluster):
    # A legacy `<type>azure_blob_storage</type>` disk's use_native_copy=true must be honored on
    # BACKUP/RESTORE; before the fix such disks were skipped while building the endpoint map.
    node = cluster.instances["node_legacy_native_copy"]
    azure_query(node, "DROP TABLE IF EXISTS test_legacy_native_copy SYNC")
    azure_query(
        node,
        "CREATE TABLE test_legacy_native_copy(key UInt64, data String) Engine = MergeTree() ORDER BY tuple() SETTINGS storage_policy='blob_storage_policy_legacy_native_copy'",
    )
    azure_query(node, "INSERT INTO test_legacy_native_copy VALUES (1, 'a')")

    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}')"
    azure_query(node, f"BACKUP TABLE test_legacy_native_copy TO {backup_destination}")
    azure_query(node, "DROP TABLE IF EXISTS test_legacy_native_copy_restored")

    before = get_profile_event_count(node, "AzureCopyObject")
    azure_query(
        node,
        f"RESTORE TABLE test_legacy_native_copy AS test_legacy_native_copy_restored FROM {backup_destination};",
    )
    after = get_profile_event_count(node, "AzureCopyObject")
    assert (
        after > before
    ), "legacy-declared disk's use_native_copy=true must enable native copy"
    assert (
        azure_query(node, "SELECT * from test_legacy_native_copy_restored") == "1\ta\n"
    )

    azure_query(node, "DROP TABLE test_legacy_native_copy")
    azure_query(node, "DROP TABLE test_legacy_native_copy_restored")


def test_connection_string_secrets_not_logged(cluster):
    # The disk is configured by an account key connection string, which is also its description. The
    # backup uses a SAS connection string, which the SDK appends to the blob service url as its query.
    node = cluster.instances["node_legacy_native_copy"]
    sas = generate_account_sas(
        "devstoreaccount1",
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
        resource_types=ResourceTypes(service=True, container=True, object=True),
        permission=AccountSasPermissions(
            read=True, write=True, delete=True, list=True, add=True, create=True
        ),
        expiry=datetime.datetime.now(datetime.timezone.utc)
        + datetime.timedelta(hours=1),
    )
    # URL-encoded, so it has no grep metacharacters.
    sig = sas.split("sig=")[1].split("&")[0]
    connection_string = f"BlobEndpoint={cluster.env_variables['AZURITE_STORAGE_ACCOUNT_URL']};SharedAccessSignature={sas}"

    azure_query(node, "DROP TABLE IF EXISTS test_secrets_not_logged SYNC")
    azure_query(
        node,
        "CREATE TABLE test_secrets_not_logged(key UInt64, data String) Engine = MergeTree() ORDER BY tuple() SETTINGS storage_policy='blob_storage_policy_legacy_native_copy'",
    )
    azure_query(node, "INSERT INTO test_secrets_not_logged VALUES (1, 'a')")

    backup_destination = (
        f"AzureBlobStorage('{connection_string}', 'cont', '{new_backup_name()}')"
    )
    azure_query(node, f"BACKUP TABLE test_secrets_not_logged TO {backup_destination}")
    azure_query(node, "DROP TABLE IF EXISTS test_secrets_not_logged_restored")
    azure_query(
        node,
        f"RESTORE TABLE test_secrets_not_logged AS test_secrets_not_logged_restored FROM {backup_destination}",
    )
    assert (
        azure_query(node, "SELECT * from test_secrets_not_logged_restored") == "1\ta\n"
    )

    function = f"azureBlobStorage('{connection_string}', 'cont', 'test_secrets_not_logged.csv'"
    azure_query(
        node,
        f"INSERT INTO TABLE FUNCTION {function}, 'CSV', 'auto', 'x UInt64') SELECT 42 SETTINGS azure_truncate_on_insert = 1",
    )
    assert azure_query(node, f"SELECT * FROM {function})") == "42\n"
    sources = azure_query(
        node,
        "SELECT source FROM system.schema_inference_cache WHERE source LIKE '%test_secrets_not_logged.csv'",
    )
    assert sources != "" and sig not in sources

    assert node.contains_in_log("BackupWriterAzureBlobStorage: Source description")
    assert node.contains_in_log("BackupReaderAzureBlobStorage: Source description")
    assert not node.contains_in_log("Source description.*Eby8vdM02xNO")
    assert not node.contains_in_log(f"Source description.*{sig}")

    azure_query(node, "DROP TABLE test_secrets_not_logged")
    azure_query(node, "DROP TABLE test_secrets_not_logged_restored")


def test_reload_config_keeps_azure_endpoint_settings(cluster):
    # use_native_copy=true must survive SYSTEM RELOAD CONFIG (settings reloaded, not dropped).
    node = cluster.instances["node_native_copy"]
    azure_query(node, "DROP TABLE IF EXISTS test_reload_native_copy SYNC")
    azure_query(
        node,
        "CREATE TABLE test_reload_native_copy(key UInt64, data String) Engine = MergeTree() ORDER BY tuple() SETTINGS storage_policy='blob_storage_policy_native_copy'",
    )
    azure_query(node, "INSERT INTO test_reload_native_copy VALUES (1, 'a')")

    # First BACKUP/RESTORE also lazily loads the endpoint settings map.
    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}')"
    azure_query(node, f"BACKUP TABLE test_reload_native_copy TO {backup_destination}")
    azure_query(node, "DROP TABLE IF EXISTS test_reload_native_copy_r1")
    before = get_profile_event_count(node, "AzureCopyObject")
    azure_query(
        node,
        f"RESTORE TABLE test_reload_native_copy AS test_reload_native_copy_r1 FROM {backup_destination};",
    )
    after = get_profile_event_count(node, "AzureCopyObject")
    assert after > before, "disk use_native_copy=true must enable native copy"

    # Settings must be reloaded here, not wiped.
    azure_query(node, "SYSTEM RELOAD CONFIG")

    backup_destination = f"AzureBlobStorage('{cluster.env_variables['AZURITE_CONNECTION_STRING']}', 'cont', '{new_backup_name()}')"
    azure_query(node, f"BACKUP TABLE test_reload_native_copy TO {backup_destination}")
    azure_query(node, "DROP TABLE IF EXISTS test_reload_native_copy_r2")
    before = get_profile_event_count(node, "AzureCopyObject")
    azure_query(
        node,
        f"RESTORE TABLE test_reload_native_copy AS test_reload_native_copy_r2 FROM {backup_destination};",
    )
    after = get_profile_event_count(node, "AzureCopyObject")
    assert after > before, "use_native_copy=true must survive SYSTEM RELOAD CONFIG"

    azure_query(node, "DROP TABLE test_reload_native_copy")
    azure_query(node, "DROP TABLE test_reload_native_copy_r1")
    azure_query(node, "DROP TABLE test_reload_native_copy_r2")


def test_restore_incremental_downloads_each_pack_once(cluster):
    # RESTORE from Azure downloads each pack of a backup and of its base once, and reads members from there.
    # Red if BackupPackDownloads != the number of pack objects, if a Log file that grew since the base restores wrong, if
    # the downloaded packs bypass their temporary data scope, or if they outlive the restore.
    node = cluster.instances["node"]
    port = cluster.env_variables["AZURITE_PORT"]
    connection_string = cluster.env_variables["AZURITE_CONNECTION_STRING"]
    name = "test_restore_downloads_each_pack_once"
    log_table = f"{name}_log"
    backups = [new_backup_name(), new_backup_name()]
    small_parts = {
        "max_block_size": 100,
        "max_insert_block_size": 100,
        "min_insert_block_size_rows": 0,
        "min_insert_block_size_bytes": 0,
        "max_insert_threads": 1,
    }

    def insert(start):
        azure_query(
            node,
            f"INSERT INTO {name} SELECT number, toString(number) FROM numbers({start}, 3000)",
            settings=small_parts,
        )
        # A Log table's files grow on insert, so the incremental backup stores only their new bytes.
        azure_query(
            node,
            f"INSERT INTO {log_table} SELECT number, toString(number) FROM numbers({start}, 3000)",
        )

    def destination(backup):
        return f"AzureBlobStorage('{connection_string}', 'cont', '{backup}')"

    for table in (name, log_table):
        azure_query(node, f"DROP TABLE IF EXISTS {table} SYNC")
        azure_query(node, f"DROP TABLE IF EXISTS {table}_restored SYNC")
    azure_query(
        node,
        f"CREATE TABLE {name} (a UInt64, s String) ENGINE=MergeTree ORDER BY a "
        "SETTINGS min_bytes_for_wide_part=0, min_bytes_for_full_part_storage=0",
    )
    azure_query(node, f"SYSTEM STOP MERGES {name}")
    azure_query(node, f"CREATE TABLE {log_table} (a UInt64, s String) ENGINE=Log")
    insert(0)
    azure_query(
        node,
        f"BACKUP TABLE {name}, TABLE {log_table} TO {destination(backups[0])} SETTINGS backup_use_packed_format=1",
    )
    insert(3000)
    azure_query(
        node,
        f"BACKUP TABLE {name}, TABLE {log_table} TO {destination(backups[1])} "
        f"SETTINGS backup_use_packed_format=1, base_backup={destination(backups[0])}",
    )

    manifest = get_azure_file_content(f"{backups[1]}/.backup", port)
    files = re.findall(r"<file>.*?</file>", manifest, re.S)
    assert any("<base_size>" in f and "<packed>true</packed>" in f for f in files), "no packed file grew"
    container_client = BlobServiceClient.from_connection_string(
        connection_string.replace("azurite1", "127.0.0.1")
    ).get_container_client("cont")
    pack_sizes = [
        blob.size
        for backup in backups
        for blob in container_client.list_blobs(name_starts_with=f"{backup}/packs_")
    ]
    assert len(pack_sizes) >= 2, pack_sizes

    temporary_files_query = "SELECT value FROM system.metrics WHERE metric = 'TemporaryFilesForBackupPacks'"
    temporary_files_before = azure_query(node, temporary_files_query)
    query_id = uuid.uuid4().hex
    node.query(
        f"RESTORE TABLE {name} AS {name}_restored, TABLE {log_table} AS {log_table}_restored "
        f"FROM {destination(backups[1])}",
        query_id=query_id,
    )
    for table in (name, log_table):
        expected = azure_query(node, f"SELECT count(), sum(sipHash64(*)) FROM {table}")
        assert azure_query(node, f"SELECT count(), sum(sipHash64(*)) FROM {table}_restored") == expected, table

    azure_query(node, "SYSTEM FLUSH LOGS query_log")
    downloads, download_bytes = map(
        int,
        azure_query(
            node,
            "SELECT ProfileEvents['BackupPackDownloads'], ProfileEvents['BackupPackDownloadBytes'] "
            f"FROM system.query_log WHERE query_id = '{query_id}' AND type = 'QueryFinish'",
        ).split(),
    )
    assert downloads == len(pack_sizes), f"downloads={downloads} pack_sizes={pack_sizes}"
    # The downloaded packs are written to their scope in the query's temporary data, which counts their bytes.
    assert download_bytes == sum(pack_sizes), f"download_bytes={download_bytes} pack_sizes={pack_sizes}"
    # The files are released with the backup at the end of the restore.
    assert azure_query(node, temporary_files_query) == temporary_files_before

    for table in (name, log_table):
        azure_query(node, f"DROP TABLE {table} SYNC")
        azure_query(node, f"DROP TABLE {table}_restored SYNC")
