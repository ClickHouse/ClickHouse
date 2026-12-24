import glob
import json
import re

import pytest

from helpers.iceberg_utils import (
    create_iceberg_table,
    default_upload_directory,
    get_uuid_str,
)

SETTINGS = {"allow_insert_into_iceberg": 1, "allow_expire_snapshots": 1}


def latest_metadata(table_name):
    paths = glob.glob(
        f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/metadata/v*.metadata.json"
    )
    latest = max(paths, key=lambda path: int(re.search(r"/v(\d+)[^/]*$", path).group(1)))
    with open(latest) as f:
        return json.load(f)


def history(instance, table_name):
    return instance.query(
        "SELECT count(), countIf(is_current_ancestor) FROM system.iceberg_history "
        f"WHERE database = currentDatabase() AND table = '{table_name}'"
    ).strip()


def upload_and_attach(cluster, instance, table_name, format_version):
    default_upload_directory(
        cluster,
        "s3",
        f"/iceberg_data/default/{table_name}/",
        f"/iceberg_data/default/{table_name}/",
    )
    create_iceberg_table("s3", instance, table_name, cluster, format_version=int(format_version))


@pytest.mark.parametrize("format_version", ["2", "3"])
def test_no_current_snapshot(started_cluster_iceberg_with_spark, format_version):
    """Iceberg Java writes `current-snapshot-id` = -1 for a format-version 2 table without a
    current snapshot and JSON null for format-version 3. ClickHouse must treat both the same."""
    cluster = started_cluster_iceberg_with_spark
    instance = cluster.instances["node1"]
    spark = cluster.spark_session
    expected_id = None if format_version == "3" else -1

    # A table whose only snapshot is staged by Write-Audit-Publish, so it is not current.
    staged = f"test_no_current_snapshot_staged_{format_version}_{get_uuid_str()}"
    spark.sql(
        f"CREATE TABLE {staged} (id bigint, data string) USING iceberg "
        f"TBLPROPERTIES ('format-version' = '{format_version}', 'write.wap.enabled' = 'true')"
    )
    spark.conf.set("spark.wap.id", get_uuid_str())
    try:
        spark.sql(f"INSERT INTO {staged} VALUES (1, 'a'), (2, 'b')")
    finally:
        spark.conf.unset("spark.wap.id")

    metadata = latest_metadata(staged)
    assert "current-snapshot-id" in metadata and metadata["current-snapshot-id"] == expected_id, metadata
    assert len(metadata["snapshots"]) == 1, metadata
    assert "main" not in metadata.get("refs", {}), metadata

    upload_and_attach(cluster, instance, staged, format_version)
    assert instance.query(f"SELECT count() FROM {staged}") == "0\n"
    assert history(instance, staged) == "1\t0"
    instance.query(
        f"ALTER TABLE {staged} EXECUTE expire_snapshots('2099-12-31 23:59:59')", settings=SETTINGS
    )
    assert instance.query(f"SELECT count() FROM {staged}") == "0\n"

    # A table that nothing has committed to yet.
    empty = f"test_no_current_snapshot_empty_{format_version}_{get_uuid_str()}"
    spark.sql(
        f"CREATE TABLE {empty} (id bigint, data string) USING iceberg "
        f"TBLPROPERTIES ('format-version' = '{format_version}')"
    )

    metadata = latest_metadata(empty)
    assert "current-snapshot-id" in metadata and metadata["current-snapshot-id"] == expected_id, metadata
    assert metadata["snapshots"] == [], metadata

    upload_and_attach(cluster, instance, empty, format_version)
    assert instance.query(f"SELECT count() FROM {empty}") == "0\n"
    instance.query(f"DELETE FROM {empty} WHERE id = 1", settings=SETTINGS)
    instance.query(f"ALTER TABLE {empty} UPDATE data = 'x' WHERE id = 1", settings=SETTINGS)

    instance.query(f"INSERT INTO {empty} VALUES (1, 'a')", settings=SETTINGS)
    assert instance.query(f"SELECT * FROM {empty} FORMAT TSV") == "1\ta\n"
    assert history(instance, empty) == "1\t1"
