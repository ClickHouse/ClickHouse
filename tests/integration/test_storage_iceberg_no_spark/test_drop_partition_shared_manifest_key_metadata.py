"""
`ALTER TABLE ... DROP PARTITION` rewrites a data manifest that also lists files of other partitions. The rewrite copies
the entries as they are, so an encrypted data file that stays in the manifest keeps its `key_metadata`.
"""
import os
import shutil
import tempfile

import avro.datafile
import avro.io

from helpers.iceberg_utils import get_uuid_str
from test_storage_iceberg_no_spark.test_local_path_traversal import (
    _download_table_from_container,
    _get_manifest_paths_from_chain,
    _modify_avro_file,
)

NOCACHE = {
    "use_iceberg_metadata_files_cache": False,
    "use_parquet_metadata_cache": False,
}
WRITE = {"allow_insert_into_iceberg": 1, **NOCACHE}


def _set_key_metadata(instance, table_name, table_path, partition):
    """Marks the data file of the partition as encrypted in the only data manifest of the current snapshot."""

    def set_key_metadata(data_file):
        if list(data_file["partition"].values()) == [partition]:
            data_file["key_metadata"] = b"key"
        return data_file

    temp_dir = tempfile.mkdtemp()
    try:
        host_path = os.path.join(temp_dir, table_name)
        os.makedirs(host_path, exist_ok=True)
        _download_table_from_container(instance, table_path, host_path)
        _, (manifest,) = _get_manifest_paths_from_chain(host_path, table_path, content_filter=0)
        _modify_avro_file(os.path.join(host_path, manifest), ["data_file"], set_key_metadata)
        instance.copy_file_to_container(os.path.join(host_path, manifest), f"{table_path}/{manifest}")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _get_live_key_metadata(instance, table_name, table_path):
    """Returns the `key_metadata` of the files that are not deleted, by partition, from the only data manifest of the current snapshot."""
    temp_dir = tempfile.mkdtemp()
    try:
        host_path = os.path.join(temp_dir, table_name)
        os.makedirs(host_path, exist_ok=True)
        _download_table_from_container(instance, table_path, host_path)
        _, (manifest,) = _get_manifest_paths_from_chain(host_path, table_path, content_filter=0)
        with open(os.path.join(host_path, manifest), "rb") as f:
            reader = avro.datafile.DataFileReader(f, avro.io.DatumReader())
            entries = [entry for entry in reader if entry["status"] != 2]
            reader.close()
        return {
            next(iter(entry["data_file"]["partition"].values())): entry["data_file"]["key_metadata"]
            for entry in entries
        }
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def test_drop_partition_shared_manifest_key_metadata(started_cluster_iceberg_no_spark):
    instance = started_cluster_iceberg_no_spark.instances["node1"]
    table_name = "test_drop_partition_shared_manifest_key_metadata_" + get_uuid_str()
    table_path = f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}"

    instance.query(
        f"CREATE TABLE {table_name} (p Int64, v String) ENGINE = IcebergLocal('{table_path}/', 'Parquet') PARTITION BY p",
        settings=WRITE,
    )
    # One manifest lists the data files of all three partitions.
    instance.query(
        f"INSERT INTO {table_name} VALUES (0, 'a'), (1, 'b'), (2, 'c')",
        settings={"iceberg_insert_single_manifest_for_all_partitions": 1, **WRITE},
    )

    # The encrypted file is dropped.
    _set_key_metadata(instance, table_name, table_path, partition=0)
    instance.query(f"ALTER TABLE {table_name} DROP PARTITION 0", settings=WRITE)
    assert instance.query(f"SELECT * FROM {table_name} ORDER BY p", settings=NOCACHE) == "1\tb\n2\tc\n"

    # The encrypted file stays in the manifest.
    _set_key_metadata(instance, table_name, table_path, partition=1)
    instance.query(f"ALTER TABLE {table_name} DROP PARTITION 2", settings=WRITE)
    assert instance.query(f"SELECT * FROM {table_name} ORDER BY p", settings=NOCACHE) == "1\tb\n"
    assert _get_live_key_metadata(instance, table_name, table_path) == {1: b"key"}
