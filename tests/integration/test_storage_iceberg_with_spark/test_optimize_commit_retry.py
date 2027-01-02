"""OPTIMIZE (data compaction) that loses the commit race retries on top of the snapshot that won it."""

import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from helpers.iceberg_utils import create_iceberg_table, default_upload_directory, get_uuid_str

FAILPOINT = "iceberg_compaction_pause_before_metadata_commit"
WRITE_SETTINGS = {"allow_insert_into_iceberg": 1, "mutations_sync": 2}


@pytest.mark.parametrize("storage_type", ["s3", "local"])
def test_optimize_commit_retry(started_cluster_iceberg_with_spark, storage_type):
    cluster = started_cluster_iceberg_with_spark
    instance = cluster.instances["node1"]
    table_name = f"test_optimize_commit_retry_{storage_type}_{get_uuid_str()}"

    create_iceberg_table(storage_type, instance, table_name, cluster, schema="(a Int64)", format_version=2)
    instance.query(f"INSERT INTO {table_name} VALUES (1), (2), (3)", settings=WRITE_SETTINGS)
    instance.query(f"ALTER TABLE {table_name} DELETE WHERE a = 2", settings=WRITE_SETTINGS)

    def snapshots():
        return instance.query(
            f"SELECT snapshot_id, parent_id, operation FROM system.iceberg_history "
            f"WHERE database = currentDatabase() AND table = '{table_name}' ORDER BY made_current_at"
        ).strip().splitlines()

    instance.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        optimize = executor.submit(
            instance.query,
            f"OPTIMIZE TABLE {table_name}",
            settings={"allow_experimental_iceberg_compaction": 1},
            timeout=120,
        )
        instance.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=60)

        # Commit while OPTIMIZE is paused, so that its first commit attempt fails.
        instance.query(f"INSERT INTO {table_name} VALUES (4)", settings=WRITE_SETTINGS)
        insert_snapshot_id = snapshots()[-1].split("\t")[0]

        instance.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
        optimize.result(timeout=120)
    finally:
        # A failpoint left enabled would pause the next test. Disabling it twice is harmless.
        instance.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
        executor.shutdown(wait=False)

    _, parent_id, operation = snapshots()[-1].split("\t")
    assert (parent_id, operation) == (insert_snapshot_id, "REPLACE")
    assert instance.query(f"SELECT a FROM {table_name} ORDER BY a") == "1\n3\n4\n"
    assert instance.query(
        f"SELECT countIf(content = 'POSITION_DELETE') FROM system.iceberg_files "
        f"WHERE database = currentDatabase() AND table = '{table_name}'"
    ) == "0\n"


def test_optimize_commit_retry_after_name_mapping_change(started_cluster_iceberg_with_spark, tmp_path):
    """The data file has no field ids. A file rewritten through the old mapping is not committed under the new one."""
    cluster = started_cluster_iceberg_with_spark
    instance = cluster.instances["node1"]
    spark = cluster.spark_session
    table_name = f"test_optimize_commit_retry_name_mapping_{get_uuid_str()}"
    table_dir = f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}"

    spark.sql(f"CREATE TABLE {table_name} (a BIGINT, b BIGINT) USING iceberg TBLPROPERTIES ('format-version' = '2')")
    source_dir = f"{table_dir}/data/import"
    spark.sql("SELECT * FROM VALUES (1L, 10L), (2L, 20L), (3L, 30L) AS t(a, b)").coalesce(1).write.parquet(source_dir)
    # `add_files` also sets `schema.name-mapping.default`.
    spark.sql(f"CALL spark_catalog.system.add_files(table => '{table_name}', source_table => '`parquet`.`{source_dir}`')")
    default_upload_directory(cluster, "local", table_dir, table_dir)

    create_iceberg_table("local", instance, table_name, cluster)
    instance.query(f"ALTER TABLE {table_name} DELETE WHERE a = 2", settings=WRITE_SETTINGS)
    assert instance.query(f"SELECT a, b FROM {table_name} ORDER BY a") == "1\t10\n3\t30\n"

    def metadata_path(version):
        return f"{table_dir}/metadata/v{version}.metadata.json"

    version = max(
        int(name[1 : -len(".metadata.json")])
        for name in instance.exec_in_container(["ls", f"{table_dir}/metadata"]).split()
        if name.startswith("v") and name.endswith(".metadata.json")
    )

    instance.query(f"SYSTEM ENABLE FAILPOINT {FAILPOINT}")
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        optimize = executor.submit(
            instance.query,
            f"OPTIMIZE TABLE {table_name}",
            settings={"allow_experimental_iceberg_compaction": 1},
            timeout=120,
        )
        instance.query(f"SYSTEM WAIT FAILPOINT {FAILPOINT} PAUSE", timeout=60)

        # Another writer removes `b` from the mapping, so the column is not in the data file any more.
        metadata = json.loads(instance.exec_in_container(["cat", metadata_path(version)]))
        mapping = json.loads(metadata["properties"]["schema.name-mapping.default"])
        metadata["properties"]["schema.name-mapping.default"] = json.dumps([f for f in mapping if "b" not in f["names"]])
        local_path = tmp_path / "metadata.json"
        local_path.write_text(json.dumps(metadata))
        instance.copy_file_to_container(str(local_path), metadata_path(version + 1))
        assert instance.query(f"SELECT a, b FROM {table_name} ORDER BY a") == "1\t\\N\n3\t\\N\n"

        instance.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
        optimize.result(timeout=120)
    finally:
        instance.query(f"SYSTEM DISABLE FAILPOINT {FAILPOINT}")
        executor.shutdown(wait=False)

    assert instance.query(
        f"SELECT countIf(content = 'POSITION_DELETE') FROM system.iceberg_files "
        f"WHERE database = currentDatabase() AND table = '{table_name}'"
    ) == "0\n"
    assert instance.query(f"SELECT a, b FROM {table_name} ORDER BY a") == "1\t\\N\n3\t\\N\n"
