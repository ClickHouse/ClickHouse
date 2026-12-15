import io
import json
import os
import re
import tempfile
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from helpers.iceberg_utils import (
    create_iceberg_table,
    default_download_directory,
    get_uuid_str,
)


ICEBERG_SETTINGS = {
    "allow_insert_into_iceberg": 1,
    "allow_experimental_iceberg_add_files": 1,
}

# Path of the table location in metadata form (with a leading slash); this is the
# form `add_files` expects, the same one native writes register in manifests.
TABLE_PREFIX = "/var/lib/clickhouse/user_files/iceberg_data/default"
# Storage key prefix inside the MinIO bucket (no leading slash).
S3_KEY_PREFIX = "var/lib/clickhouse/user_files/iceberg_data/default"


# ---------------------------------------------------------------------------
# Test environment — binds cluster/instance/storage_type/table_name once
# so individual tests only express the add_files-specific logic.
# ---------------------------------------------------------------------------

class AddFilesTestEnv:
    def __init__(self, cluster, storage_type, table_prefix, schema="(x Int32)", format_version=2, partition_by=""):
        self.cluster = cluster
        self.instance = cluster.instances["node1"]
        self.storage_type = storage_type
        self.table_name = f"{table_prefix}_{storage_type}_{get_uuid_str()}"
        create_iceberg_table(
            storage_type, self.instance, self.table_name,
            self.cluster, schema, format_version,
            partition_by=partition_by,
        )

    # -- paths ---------------------------------------------------------------

    def table_path(self, subdir, filename):
        """Metadata-form path of a file below the table root, as passed to add_files."""
        return f"{TABLE_PREFIX}/{self.table_name}/{subdir}/{filename}"

    # -- standalone parquet files ---------------------------------------------

    def write_parquet(self, subdir, filename, select_sql):
        """Produce a standalone parquet file (written by ClickHouse itself, so the
        footer matches what Iceberg writers produce) at {table}/{subdir}/{filename}."""
        if self.storage_type == "local":
            target_dir = f"{TABLE_PREFIX}/{self.table_name}/{subdir}"
            self.instance.exec_in_container(["bash", "-c", f"mkdir -p {target_dir}"])
            self.instance.query(
                f"INSERT INTO TABLE FUNCTION "
                f"file('iceberg_data/default/{self.table_name}/{subdir}/{filename}') "
                f"{select_sql} FORMAT Parquet"
            )
        else:
            # Write the file inside the container and pull it out with a
            # binary-safe copy; the host instance dir is not assumed to be
            # reachable from the pytest side.
            tmp_filename = f"add_files_tmp_{get_uuid_str()}.parquet"
            container_path = f"/var/lib/clickhouse/user_files/{tmp_filename}"
            self.instance.query(
                f"INSERT INTO TABLE FUNCTION "
                f"file('{tmp_filename}') "
                f"{select_sql} FORMAT Parquet"
            )
            host_path = os.path.join(tempfile.gettempdir(), tmp_filename)
            self.instance.copy_file_from_container(container_path, host_path)
            with open(host_path, "rb") as f:
                data = f.read()
            os.remove(host_path)
            self.instance.exec_in_container(["rm", "-f", container_path])
            self.put_file(subdir, filename, data)

    def write_parquet_arrow(self, subdir, filename, table, **write_options):
        """Write a parquet file with pyarrow, to get representations that ClickHouse itself
        does not produce (other timestamp units, missing statistics, ...)."""
        buffer = io.BytesIO()
        pq.write_table(table, buffer, **write_options)
        self.put_file(subdir, filename, buffer.getvalue())

    def put_file(self, subdir, filename, data):
        if self.storage_type == "local":
            host_path = os.path.join(tempfile.gettempdir(), f"add_files_tmp_{get_uuid_str()}.parquet")
            with open(host_path, "wb") as f:
                f.write(data)
            target_dir = f"{TABLE_PREFIX}/{self.table_name}/{subdir}"
            self.instance.exec_in_container(["bash", "-c", f"mkdir -p {target_dir}"])
            self.instance.copy_file_to_container(host_path, f"{target_dir}/{filename}")
            os.remove(host_path)
        else:
            key = f"{S3_KEY_PREFIX}/{self.table_name}/{subdir}/{filename}"
            self.cluster.minio_client.put_object(
                self.cluster.minio_bucket, key, io.BytesIO(data), len(data),
            )

    # -- command execution -----------------------------------------------------

    def add_files_query(self, paths, check_duplicate_files=None, allow_missing_columns=None):
        if isinstance(paths, str):
            paths_sql = f"'{paths}'"
        else:
            paths_sql = "[" + ", ".join(f"'{p}'" for p in paths) + "]"
        args = [paths_sql]
        if check_duplicate_files is not None:
            args.append(f"check_duplicate_files = {check_duplicate_files}")
        if allow_missing_columns is not None:
            args.append(f"allow_missing_columns = {allow_missing_columns}")
        return f"ALTER TABLE {self.table_name} EXECUTE add_files({', '.join(args)});"

    @staticmethod
    def parse_metrics(raw):
        counts = {}
        for line in raw.strip().split("\n"):
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) == 2:
                counts[parts[0]] = int(parts[1])
        return counts

    def add_files(self, paths, **kwargs):
        raw = self.instance.query(self.add_files_query(paths, **kwargs), settings=ICEBERG_SETTINGS)
        return self.parse_metrics(raw)

    def add_files_error(self, paths, **kwargs):
        return self.instance.query_and_get_error(self.add_files_query(paths, **kwargs), settings=ICEBERG_SETTINGS)

    # -- helpers ----------------------------------------------------------------

    def insert(self, values):
        self.instance.query(f"INSERT INTO {self.table_name} VALUES {values};", settings=ICEBERG_SETTINGS)

    def query(self, sql):
        return self.instance.query(sql, settings=ICEBERG_SETTINGS)

    def count(self):
        return int(self.query(f"SELECT count() FROM {self.table_name}"))


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("storage_type", ["local", "s3"])
@pytest.mark.parametrize("format_version", [1, 2])
def test_add_files_basic(started_cluster_iceberg_with_spark, storage_type, format_version):
    """Register one external parquet file into an empty table and read it back."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_basic", format_version=format_version)

    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(number + 1) AS x FROM numbers(3)")
    counts = env.add_files(env.table_path("data/import", "f1.parquet"))

    assert counts["files_registered"] == 1, f"got {counts}"
    assert counts["rows_registered"] == 3, f"got {counts}"
    assert counts["manifests_written"] == 1, f"got {counts}"
    assert counts["bytes_registered"] > 0, f"got {counts}"
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "1\n2\n3\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_array_form_multiple(started_cluster_iceberg_with_spark, storage_type):
    """The array form registers several files in one snapshot."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_array")

    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(number) AS x FROM numbers(3)")
    env.write_parquet("data/import", "f2.parquet", "SELECT toInt32(number + 10) AS x FROM numbers(3)")
    counts = env.add_files([
        env.table_path("data/import", "f1.parquet"),
        env.table_path("data/import", "f2.parquet"),
    ])

    assert counts["files_registered"] == 2, f"got {counts}"
    assert counts["rows_registered"] == 6, f"got {counts}"
    assert env.count() == 6
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "0\n1\n2\n10\n11\n12\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_onto_nonempty_table(started_cluster_iceberg_with_spark, storage_type):
    """Registration appends a snapshot on top of natively-written data."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_nonempty")

    env.insert("(1), (2)")
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(number + 100) AS x FROM numbers(3)")
    counts = env.add_files(env.table_path("data/import", "f1.parquet"))

    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.count() == 5
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "1\n2\n100\n101\n102\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_trailing_slash_expansion(started_cluster_iceberg_with_spark, storage_type):
    """A path ending with '/' registers every *.parquet below it, skipping hidden files."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_expand")

    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    env.write_parquet("data/import", "f2.parquet", "SELECT toInt32(2) AS x")
    env.write_parquet("data/import", ".hidden.parquet", "SELECT toInt32(3) AS x")

    counts = env.add_files(env.table_path("data/import", ""))

    assert counts["files_registered"] == 2, f"got {counts}"
    assert env.count() == 2
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "1\n2\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_partitioned_identity(started_cluster_iceberg_with_spark, storage_type):
    """Single-partition files register into an identity-partitioned table; a file
    spanning two partition values is rejected."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_identity",
        partition_by="identity(x)",
    )

    env.write_parquet("data/import", "f7.parquet", "SELECT toInt32(7) AS x FROM numbers(3)")
    counts = env.add_files(env.table_path("data/import", "f7.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert counts["partitions_touched"] == 1, f"got {counts}"

    env.write_parquet("data/import", "f8.parquet", "SELECT toInt32(8) AS x FROM numbers(2)")
    counts = env.add_files(env.table_path("data/import", "f8.parquet"))
    assert counts["partitions_touched"] == 1, f"got {counts}"
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "7\n7\n7\n8\n8\n"

    env.write_parquet("data/import", "mixed.parquet", "SELECT toInt32(7) AS x UNION ALL SELECT toInt32(8) AS x")
    error = env.add_files_error(env.table_path("data/import", "mixed.parquet"))
    assert "spans more than one partition" in error, f"got {error}"
    # The failed registration must not have committed anything.
    assert env.count() == 5


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_day_transform(started_cluster_iceberg_with_spark, storage_type):
    """The day() transform is validated from footer bounds: same-day file registers,
    a file crossing midnight is rejected."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_day",
        schema="(d DateTime64(6))",
        partition_by="toRelativeDayNum(d)",
    )

    # An Iceberg `timestamp` is stored with `isAdjustedToUTC=false`, which is what pyarrow writes for a timestamp without a
    # time zone; the `file` function of ClickHouse writes `DateTime64` adjusted to UTC, which is a `timestamptz`.
    def write_timestamps(filename, micros):
        schema = pa.schema([pa.field("d", pa.timestamp("us"), nullable=False)])
        env.write_parquet_arrow("data/import", filename, pa.table({"d": pa.array(micros, type=pa.timestamp("us"))}, schema=schema))

    # 2024-01-01 10:00:00 and 2024-01-01 23:00:00
    write_timestamps("same_day.parquet", [1704103200000000, 1704150000000000])
    counts = env.add_files(env.table_path("data/import", "same_day.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.count() == 2

    # 2024-01-01 10:00:00 and 2024-01-02 10:00:00
    write_timestamps("two_days.parquet", [1704103200000000, 1704189600000000])
    error = env.add_files_error(env.table_path("data/import", "two_days.parquet"))
    assert "spans more than one partition" in error, f"got {error}"
    assert env.count() == 2


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_duplicate_detection(started_cluster_iceberg_with_spark, storage_type):
    """Duplicates against the current snapshot and inside the input are rejected by
    default; check_duplicate_files = 0 disables the check."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_dup")

    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    path = env.table_path("data/import", "f1.parquet")

    counts = env.add_files(path)
    assert counts["files_registered"] == 1, f"got {counts}"

    error = env.add_files_error(path)
    assert "already registered in the current snapshot" in error, f"got {error}"

    error = env.add_files_error([path, path])
    assert "listed twice" in error, f"got {error}"

    counts = env.add_files(path, check_duplicate_files=0)
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.count() == 2


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_allow_missing_columns(started_cluster_iceberg_with_spark, storage_type):
    """A file lacking a schema column is rejected by default and readable with
    allow_missing_columns = 1 (missing values read as NULL)."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_missing",
        schema="(x Int32, y Nullable(String))",
    )

    env.write_parquet("data/import", "only_x.parquet", "SELECT toInt32(1) AS x")
    path = env.table_path("data/import", "only_x.parquet")

    error = env.add_files_error(path)
    assert "lacks column" in error, f"got {error}"
    assert "'y'" in error, f"got {error}"

    counts = env.add_files(path, allow_missing_columns=1)
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.query(f"SELECT x, y FROM {env.table_name}") == "1\t\\N\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_argument_errors(started_cluster_iceberg_with_spark, storage_type):
    """Missing files, non-parquet paths, and bucket-partitioned tables are rejected."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_args")

    error = env.add_files_error(env.table_path("data", "nonexistent.parquet"))
    assert "does not exist" in error, f"got {error}"

    error = env.add_files_error(env.table_path("data", "f1.orc"))
    assert ".parquet" in error, f"got {error}"

    env_bucket = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_bucket",
        partition_by="icebergBucket(4, x)",
    )
    env_bucket.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    error = env_bucket.add_files_error(env_bucket.table_path("data/import", "f1.parquet"))
    assert "bucket transform" in error, f"got {error}"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_rejects_mismatched_types(started_cluster_iceberg_with_spark, storage_type):
    """Footer statistics are used as Iceberg bounds as they are, so a file whose column is stored
    differently from the Iceberg type must be rejected. A matching file registers, and filters
    on its bounds return every matching row."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_types",
        schema="(x Nullable(Int64), d Nullable(DateTime64(6)))",
    )

    timestamps = [1704103200000000 + i * 1000000 for i in range(10)]  # 2024-01-01 10:00:00 + i seconds

    # INT32 data for an Iceberg `long` column: the bounds would be 4 bytes instead of 8.
    env.write_parquet_arrow("data/import", "int32.parquet", pa.table({
        "x": pa.array(range(1, 11), type=pa.int32()),
        "d": pa.array(timestamps, type=pa.timestamp("us")),
    }))
    error = env.add_files_error(env.table_path("data/import", "int32.parquet"))
    assert "does not match the Iceberg type 'long'" in error, f"got {error}"

    # Nanosecond timestamps: the bounds would be read as microseconds.
    env.write_parquet_arrow("data/import", "ns.parquet", pa.table({
        "x": pa.array(range(1, 11), type=pa.int64()),
        "d": pa.array([t * 1000 for t in timestamps], type=pa.timestamp("ns")),
    }))
    error = env.add_files_error(env.table_path("data/import", "ns.parquet"))
    assert "does not match the Iceberg type" in error, f"got {error}"

    # A string column for an integer field.
    env.write_parquet_arrow("data/import", "string.parquet", pa.table({
        "x": pa.array([str(i) for i in range(1, 11)], type=pa.string()),
        "d": pa.array(timestamps, type=pa.timestamp("us")),
    }))
    error = env.add_files_error(env.table_path("data/import", "string.parquet"))
    assert "does not match the Iceberg type 'long'" in error, f"got {error}"

    assert env.count() == 0

    env.write_parquet_arrow("data/import", "ok.parquet", pa.table({
        "x": pa.array(range(1, 11), type=pa.int64()),
        "d": pa.array(timestamps, type=pa.timestamp("us")),
    }))
    counts = env.add_files(env.table_path("data/import", "ok.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE x = 5") == "1\n"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE x > 8") == "2\n"
    assert env.query(
        f"SELECT count() FROM {env.table_name} WHERE d >= toDateTime64('2024-01-01 10:00:08', 6, 'UTC')"
    ) == "2\n"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_partition_value_needs_statistics(started_cluster_iceberg_with_spark, storage_type):
    """The partition value is derived from footer statistics. A file without them must be rejected
    instead of being registered in the null partition; a file whose values are all null does belong
    to the null partition."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_no_stats",
        schema="(s Nullable(String))",
        partition_by="identity(s)",
    )

    values = pa.table({"s": pa.array(["abc"] * 3, type=pa.string())})
    env.write_parquet_arrow("data/import", "no_stats.parquet", values, write_statistics=False)
    error = env.add_files_error(env.table_path("data/import", "no_stats.parquet"))
    assert "no complete min/max statistics" in error, f"got {error}"
    assert env.count() == 0

    env.write_parquet_arrow("data/import", "stats.parquet", values)
    counts = env.add_files(env.table_path("data/import", "stats.parquet"))
    assert counts["partitions_touched"] == 1, f"got {counts}"

    env.write_parquet_arrow("data/import", "nulls.parquet", pa.table({"s": pa.array([None, None], type=pa.string())}))
    counts = env.add_files(env.table_path("data/import", "nulls.parquet"))
    assert counts["partitions_touched"] == 1, f"got {counts}"

    assert env.query(f"SELECT count() FROM {env.table_name} WHERE s = 'abc'") == "3\n"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE s IS NULL") == "2\n"
    assert env.count() == 5


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_requires_setting(started_cluster_iceberg_with_spark, storage_type):
    """add_files is experimental and gated by its own setting."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_setting")
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")

    error = env.instance.query_and_get_error(
        env.add_files_query(env.table_path("data/import", "f1.parquet")),
        settings={"allow_insert_into_iceberg": 1},
    )
    assert "allow_experimental_iceberg_add_files" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_rejects_paths_outside_table_location(started_cluster_iceberg_with_spark, storage_type):
    """Files are read and registered through the table's storage, so only files under the table
    location may be registered: not the files of another table, not a sibling directory sharing
    the prefix, and not a path escaping the location with '..'."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_outside")
    other = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_outside_other")
    other.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")

    for path in [
        other.table_path("data/import", "f1.parquet"),
        other.table_path("data/import", ""),
        f"{TABLE_PREFIX}/{env.table_name}_sibling/data/f1.parquet",
    ]:
        error = env.add_files_error(path)
        assert "is not under the table location" in error, f"{path}: got {error}"

    error = env.add_files_error(env.table_path("data", f"../../{other.table_name}/data/import/f1.parquet"))
    assert "relative components" in error, f"got {error}"

    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_empty_directory(started_cluster_iceberg_with_spark, storage_type):
    """A directory without parquet files is an error instead of an empty snapshot."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_empty_dir")
    env.write_parquet("data/import", ".hidden.parquet", "SELECT toInt32(1) AS x")

    error = env.add_files_error(env.table_path("data/import", ""))
    assert "contains no parquet files" in error, f"got {error}"

    snapshots = env.query(f"SELECT count() FROM system.iceberg_history WHERE table = '{env.table_name}'")
    assert snapshots == "0\n", f"got {snapshots}"


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_missing_required_column(started_cluster_iceberg_with_spark, storage_type):
    """A missing column reads as NULL, so allow_missing_columns = 1 does not cover required fields."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_missing_required",
        schema="(x Int32, y Int32)",
    )
    env.write_parquet_arrow("data/import", "only_x.parquet", pa.table({"x": pa.array([1], type=pa.int32())}))
    path = env.table_path("data/import", "only_x.parquet")

    error = env.add_files_error(path, allow_missing_columns=1)
    assert "required in the table schema" in error, f"got {error}"
    assert "'y'" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_rejects_unsupported_representations(started_cluster_iceberg_with_spark, storage_type):
    """Decimal columns and millisecond timestamps would need their bounds converted to the Iceberg
    encoding, so they are rejected rather than registered with wrong bounds."""
    env_decimal = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_decimal",
        schema="(x Nullable(Decimal(9, 2)))",
    )
    env_decimal.write_parquet_arrow("data/import", "decimal.parquet", pa.table({
        "x": pa.array([Decimal("1.00"), Decimal("-2.00")], type=pa.decimal128(9, 2)),
    }))
    error = env_decimal.add_files_error(env_decimal.table_path("data/import", "decimal.parquet"))
    assert "which add_files does not support yet" in error, f"got {error}"
    assert env_decimal.count() == 0

    env_ts = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_ts_millis",
        schema="(d Nullable(DateTime64(6)))",
        partition_by="toRelativeDayNum(d)",
    )
    env_ts.write_parquet_arrow("data/import", "millis.parquet", pa.table({
        "d": pa.array([1704103200000, 1704103201000], type=pa.timestamp("ms")),
    }), coerce_timestamps="ms")
    error = env_ts.add_files_error(env_ts.table_path("data/import", "millis.parquet"))
    assert "does not match the Iceberg type" in error, f"got {error}"
    assert env_ts.count() == 0


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_truncate_multibyte(started_cluster_iceberg_with_spark, storage_type):
    """truncate[N] keeps N code points, as a native insert does: a registered file lands in the same
    partition as natively inserted rows, so partition pruning keeps both."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_truncate_utf8",
        schema="(s Nullable(String))",
        partition_by="icebergTruncate(2, s)",
    )
    env.insert("('äöü')")

    env.write_parquet_arrow("data/import", "same.parquet", pa.table({"s": pa.array(["äöü", "äöx"], type=pa.string())}))
    counts = env.add_files(env.table_path("data/import", "same.parquet"))
    assert counts["partitions_touched"] == 1, f"got {counts}"

    # 'äb' and 'äc' share their first 2 bytes, but not their first 2 code points.
    env.write_parquet_arrow("data/import", "two.parquet", pa.table({"s": pa.array(["äb", "äc"], type=pa.string())}))
    error = env.add_files_error(env.table_path("data/import", "two.parquet"))
    assert "spans more than one partition" in error, f"got {error}"

    pruning = {"use_iceberg_partition_pruning": 1}
    assert env.instance.query(
        f"SELECT count() FROM {env.table_name} WHERE s = 'äöü'", settings=pruning
    ) == "2\n"
    assert env.instance.query(
        f"SELECT count() FROM {env.table_name} WHERE s = 'äöx'", settings=pruning
    ) == "1\n"
    assert env.count() == 3


def download_for_spark(cluster, storage_type, table_name):
    """Copy the table to the host for Spark and point the version hint at the latest metadata file.
    Returns the local table directory and the parsed latest metadata."""
    local_dir = f"/var/lib/clickhouse/user_files/iceberg_data/default/{table_name}/"
    default_download_directory(cluster, storage_type, local_dir, local_dir)
    metadata_dir = os.path.join(local_dir, "metadata")
    versions = {}
    for name in os.listdir(metadata_dir):
        match = re.match(r"v(\d+)(?:[-.].*)?\.metadata\.json$", name)
        if match:
            versions[int(match.group(1))] = name
    latest = max(versions)
    with open(os.path.join(metadata_dir, "version-hint.text"), "w") as hint:
        hint.write(str(latest))
    with open(os.path.join(metadata_dir, versions[latest])) as f:
        return local_dir, json.load(f)


def patch_metadata(env, patch):
    """Rewrite the latest metadata file of a table on local storage with `patch(metadata)` applied, to get a schema or a
    property that ClickHouse does not create."""
    metadata_dir = f"{TABLE_PREFIX}/{env.table_name}/metadata"
    metadata_name = env.instance.exec_in_container(
        ["bash", "-c", f"ls {metadata_dir} | grep '\\.metadata\\.json$' | sort -V | tail -n 1"]).strip()
    metadata = json.loads(env.instance.exec_in_container(["cat", f"{metadata_dir}/{metadata_name}"]))
    patch(metadata)
    host_path = os.path.join(tempfile.gettempdir(), f"add_files_metadata_{get_uuid_str()}.json")
    with open(host_path, "w") as f:
        json.dump(metadata, f)
    env.instance.copy_file_to_container(host_path, f"{metadata_dir}/{metadata_name}")
    os.remove(host_path)
    # The file keeps its name, so the parsed metadata that ClickHouse cached for it would hide the patch.
    env.instance.query("SYSTEM DROP ICEBERG METADATA CACHE")


def name_mapping_of(metadata):
    """Field id -> names of the default name mapping, over all nesting levels."""
    result = {}

    def walk(entries):
        for entry in entries:
            result[entry["field-id"]] = entry["names"]
            walk(entry.get("fields", []))

    walk(json.loads(metadata["properties"]["schema.name-mapping.default"]))
    return result


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_spark_reads_by_name(started_cluster_iceberg_with_spark, storage_type):
    """Registered files carry no Iceberg field ids. add_files sets the default name mapping, so Spark
    maps their columns by name, even when the file's column order differs from the schema."""
    cluster = started_cluster_iceberg_with_spark
    env = AddFilesTestEnv(
        cluster, storage_type, "test_add_spark",
        schema="(a Nullable(Int32), b Nullable(String))",
    )
    env.write_parquet_arrow("data/import", "reordered.parquet", pa.table({
        "b": pa.array(["x", "y"], type=pa.string()),
        "a": pa.array([1, 2], type=pa.int32()),
    }))
    env.add_files(env.table_path("data/import", "reordered.parquet"))
    assert env.query(f"SELECT a, b FROM {env.table_name} ORDER BY a") == "1\tx\n2\ty\n"

    local_dir, metadata = download_for_spark(cluster, storage_type, env.table_name)
    assert sorted(names[0] for names in name_mapping_of(metadata).values()) == ["a", "b"]
    rows = cluster.spark_session.read.format("iceberg").load(local_dir).collect()
    assert sorted((row["a"], row["b"]) for row in rows) == [(1, "x"), (2, "y")]


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_add_files_nulls_in_required_column(started_cluster_iceberg_with_spark, storage_type):
    """A required field must have a value in every row, so a file with nulls in its column, or without
    the null counts that prove it has none, is rejected. A column that cannot hold nulls needs no counts."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_required_nulls",
        schema="(x Int32)",
    )

    env.write_parquet_arrow("data/import", "nulls.parquet", pa.table({"x": pa.array([1, None], type=pa.int32())}))
    error = env.add_files_error(env.table_path("data/import", "nulls.parquet"))
    assert "contains 1 null(s)" in error, f"got {error}"

    env.write_parquet_arrow(
        "data/import", "no_stats.parquet", pa.table({"x": pa.array([1, 2], type=pa.int32())}), write_statistics=False)
    error = env.add_files_error(env.table_path("data/import", "no_stats.parquet"))
    assert "may contain nulls" in error, f"got {error}"
    assert env.count() == 0

    required = pa.schema([pa.field("x", pa.int32(), nullable=False)])
    env.write_parquet_arrow(
        "data/import", "required.parquet", pa.table({"x": pa.array([1, 2], type=pa.int32())}, schema=required),
        write_statistics=False)
    counts = env.add_files(env.table_path("data/import", "required.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.count() == 2


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_distinct_partitions_with_equal_concatenation(started_cluster_iceberg_with_spark, storage_type):
    """The partitions (1, 23) and (12, 3) must not be grouped into one manifest partition: filtered reads would
    prune the file of the second one."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_partition_key",
        schema="(a Int32, b Int32)",
        partition_by="(identity(a), identity(b))",
    )
    env.write_parquet("data/import", "p1.parquet", "SELECT toInt32(1) AS a, toInt32(23) AS b")
    env.write_parquet("data/import", "p2.parquet", "SELECT toInt32(12) AS a, toInt32(3) AS b")
    counts = env.add_files([env.table_path("data/import", "p1.parquet"), env.table_path("data/import", "p2.parquet")])
    assert counts["partitions_touched"] == 2, f"got {counts}"
    assert env.instance.query(
        f"SELECT a, b FROM {env.table_name} WHERE a = 12 AND b = 3", settings={"use_iceberg_partition_pruning": 1}
    ) == "12\t3\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_nulls_with_partition_value(started_cluster_iceberg_with_spark, storage_type):
    """Parquet bounds cover only the non-null values, so a file with nulls and a value spans two partitions."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_partition_nulls",
        schema="(x Nullable(Int32))",
        partition_by="identity(x)",
    )
    env.write_parquet_arrow("data/import", "mixed.parquet", pa.table({"x": pa.array([None, 7], type=pa.int32())}))
    error = env.add_files_error(env.table_path("data/import", "mixed.parquet"))
    assert "spans more than one partition" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_twice_into_format_version_1(started_cluster_iceberg_with_spark, storage_type):
    """The manifest list of format version 1 has no `content`, which the duplicate check of the second registration reads."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_v1_twice", format_version=1)
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    env.write_parquet("data/import", "f2.parquet", "SELECT toInt32(2) AS x")
    env.add_files(env.table_path("data/import", "f1.parquet"))
    counts = env.add_files(env.table_path("data/import", "f2.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "1\n2\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_timestamp_of_other_utc_adjustment(started_cluster_iceberg_with_spark, storage_type):
    """Iceberg `timestamp` and `timestamptz` share the microsecond payload but differ in `isAdjustedToUTC`,
    so a file of the other kind would be read with the wrong semantics."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_ts_kind",
        schema="(d Nullable(DateTime64(6)))",
    )
    values = [1704103200000000 + i * 1000000 for i in range(3)]
    env.write_parquet_arrow("data/import", "adjusted.parquet", pa.table({
        "d": pa.array(values, type=pa.timestamp("us", tz="UTC")),
    }))
    error = env.add_files_error(env.table_path("data/import", "adjusted.parquet"))
    assert "does not match the Iceberg type" in error, f"got {error}"
    assert env.count() == 0

    env.write_parquet_arrow("data/import", "naive.parquet", pa.table({
        "d": pa.array(values, type=pa.timestamp("us")),
    }))
    counts = env.add_files(env.table_path("data/import", "naive.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.count() == 3


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_truncates_string_bounds(started_cluster_iceberg_with_spark, storage_type):
    """The default metrics mode `truncate(16)` cuts the string bounds; the cut upper bound must stay valid,
    so a filter on the longest value still finds its row."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_truncate_bounds", schema="(s String)")
    low = "a" * 20 + "1"
    high = "a" * 20 + "9"
    env.write_parquet_arrow("data/import", "long.parquet", pa.table({"s": pa.array([low, high], type=pa.string())}))
    counts = env.add_files(env.table_path("data/import", "long.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE s = '{high}'") == "1\n"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE s = '{low}'") == "1\n"
    assert env.query(f"SELECT count() FROM {env.table_name} WHERE s > '{low}'") == "1\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_legacy_format_version_1_metadata(started_cluster_iceberg_with_spark, storage_type):
    """Valid v1 metadata may have only the legacy `schema` and `partition-spec`, which the reader accepts."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_v1_legacy", format_version=1)
    metadata_dir = f"{TABLE_PREFIX}/{env.table_name}/metadata"
    latest = env.instance.exec_in_container(
        ["bash", "-c", f"ls {metadata_dir} | grep -E '^v[0-9]+.*metadata.json$' | sort -V | tail -n 1"]
    ).strip()
    host_path = os.path.join(tempfile.gettempdir(), f"add_files_meta_{get_uuid_str()}.json")
    env.instance.copy_file_from_container(f"{metadata_dir}/{latest}", host_path)
    with open(host_path) as f:
        metadata = json.load(f)
    assert "schema" in metadata, "format version 1 metadata must carry the legacy `schema`"
    for key in ("schemas", "current-schema-id", "partition-specs", "default-spec-id", "last-partition-id"):
        metadata.pop(key, None)
    with open(host_path, "w") as f:
        json.dump(metadata, f)
    env.instance.copy_file_to_container(host_path, f"{metadata_dir}/{latest}")
    os.remove(host_path)

    assert env.count() == 0
    env.write_parquet("data/import", "one.parquet", "SELECT toInt32(1) AS x")
    counts = env.add_files(env.table_path("data/import", "one.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"
    assert env.query(f"SELECT * FROM {env.table_name}") == "1\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_duplicate_detection_normalizes_local_paths(started_cluster_iceberg_with_spark, storage_type):
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_dup_spelling")
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    env.add_files(env.table_path("data/import", "f1.parquet"))
    respelled = f"{TABLE_PREFIX}/{env.table_name}/data//import/f1.parquet"
    error = env.add_files_error(respelled)
    assert "already registered in the current snapshot" in error, f"got {error}"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_missing_collection_column(started_cluster_iceberg_with_spark, storage_type):
    """A list or a map is not a leaf of the type check, but a file without it must still be rejected."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_missing_list",
        schema="(id Int32, items Array(Int32))",
    )
    env.write_parquet("data/import", "id_only.parquet", "SELECT toInt32(1) AS id")
    error = env.add_files_error(env.table_path("data/import", "id_only.parquet"))
    assert "lacks column 'items'" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_checks_collection_element_types(started_cluster_iceberg_with_spark, storage_type):
    """The elements of a list are checked against the table schema like top-level columns."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_list_types",
        schema="(id Int32, items Array(Int32))",
    )
    env.write_parquet("data/import", "good.parquet", "SELECT toInt32(1) AS id, [toInt32(2), toInt32(3)] AS items")
    assert env.add_files(env.table_path("data/import", "good.parquet"))["files_registered"] == 1
    env.write_parquet("data/import", "strings.parquet", "SELECT toInt32(4) AS id, ['a', 'b'] AS items")
    error = env.add_files_error(env.table_path("data/import", "strings.parquet"))
    assert "does not match the Iceberg type 'int'" in error, f"got {error}"
    assert env.query(f"SELECT id, items FROM {env.table_name}") == "1\t[2,3]\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_required_struct_column(started_cluster_iceberg_with_spark, storage_type):
    """A required struct whose fields are all optional must still be present, and required, in the file."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_required_struct",
        schema="(id Int32, s Tuple(a Nullable(Int32)))",
    )
    env.write_parquet("data/import", "id_only.parquet", "SELECT toInt32(1) AS id")
    error = env.add_files_error(env.table_path("data/import", "id_only.parquet"), allow_missing_columns=1)
    assert "lacks column 's', which is required" in error, f"got {error}"

    nullable_struct = pa.schema([
        pa.field("id", pa.int32(), nullable=False),
        pa.field("s", pa.struct([pa.field("a", pa.int32())]), nullable=True),
    ])
    env.write_parquet_arrow(
        "data/import", "nullable_struct.parquet",
        pa.table({"id": pa.array([2], type=pa.int32()), "s": pa.array([None], type=nullable_struct.field("s").type)},
                 schema=nullable_struct))
    error = env.add_files_error(env.table_path("data/import", "nullable_struct.parquet"))
    assert "is optional in the file, but required" in error, f"got {error}"

    env.write_parquet("data/import", "good.parquet", "SELECT toInt32(3) AS id, tuple(toNullable(toInt32(4)))::Tuple(a Nullable(Int32)) AS s")
    assert env.add_files(env.table_path("data/import", "good.parquet"))["files_registered"] == 1
    assert env.query(f"SELECT id, s.a FROM {env.table_name}") == "3\t4\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_matches_columns_by_field_id(started_cluster_iceberg_with_spark, storage_type):
    """A reader resolves the columns of a file with field ids by id, not by name, so the statistics are attributed by id
    too: pruning by them must not skip the rows."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_field_ids", schema="(a Int32, b Int32)")
    schema = pa.schema([
        pa.field("a", pa.int32(), nullable=False, metadata={b"PARQUET:field_id": b"2"}),
        pa.field("b", pa.int32(), nullable=False, metadata={b"PARQUET:field_id": b"1"}),
    ])
    env.write_parquet_arrow(
        "data/import", "swapped.parquet",
        pa.table({"a": pa.array([10], type=pa.int32()), "b": pa.array([20], type=pa.int32())}, schema=schema))
    assert env.add_files(env.table_path("data/import", "swapped.parquet"))["files_registered"] == 1
    assert env.query(f"SELECT a, b FROM {env.table_name} WHERE a = 20") == "20\t10\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_partition_of_a_column_renamed_in_the_file(started_cluster_iceberg_with_spark, storage_type):
    """A column written under another name, with the field id of the table column, is that column: its partition value
    is derived from it rather than NULL."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_renamed_partition",
        schema="(a Nullable(Int32))", partition_by="icebergTruncate(10, a)",
    )
    schema = pa.schema([pa.field("b", pa.int32(), metadata={b"PARQUET:field_id": b"1"})])
    env.write_parquet_arrow(
        "data/import", "renamed.parquet", pa.table({"b": pa.array([7], type=pa.int32())}, schema=schema))
    assert env.add_files(env.table_path("data/import", "renamed.parquet"))["files_registered"] == 1
    assert env.query(
        f"SELECT count() FROM {env.table_name} WHERE a = 7 SETTINGS use_iceberg_partition_pruning = 1") == "1\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_truncate_of_the_smallest_integer(started_cluster_iceberg_with_spark, storage_type):
    """The truncated value of the smallest Int64 is below the range of the type, and must wrap instead of overflowing."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_truncate_min",
        schema="(x Nullable(Int64))",
        partition_by="icebergTruncate(3, x)",
    )
    env.write_parquet_arrow(
        "data/import", "min.parquet", pa.table({"x": pa.array([-(2 ** 63)], type=pa.int64())}))
    counts = env.add_files(env.table_path("data/import", "min.parquet"))
    assert counts["files_registered"] == 1, f"got {counts}"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_relative_paths(started_cluster_iceberg_with_spark, storage_type):
    """A path without a scheme or a leading slash is relative to the table location, for a file and for a directory."""
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_relative")
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x")
    env.write_parquet("data/more", "f2.parquet", "SELECT toInt32(2) AS x")
    assert env.add_files("data/import/f1.parquet")["files_registered"] == 1
    assert env.add_files("data/more/")["files_registered"] == 1
    assert env.query(f"SELECT * FROM {env.table_name} ORDER BY x") == "1\n2\n"
    error = env.add_files_error("../outside.parquet")
    assert "'..' component" in error, f"got {error}"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_row_lineage_columns(started_cluster_iceberg_with_spark, storage_type):
    env = AddFilesTestEnv(started_cluster_iceberg_with_spark, storage_type, "test_add_lineage")
    env.write_parquet("data/import", "f1.parquet", "SELECT toInt32(1) AS x, toInt64(0) AS _row_id")
    error = env.add_files_error(env.table_path("data/import", "f1.parquet"))
    assert "row lineage column" in error, f"got {error}"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_group_in_place_of_scalar(started_cluster_iceberg_with_spark, storage_type):
    """A struct of the file in place of a scalar column is incompatible, not a missing column, so allow_missing_columns
    must not admit it."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_group_for_scalar",
        schema="(a Nullable(Int32))",
    )
    env.write_parquet_arrow("data/import", "group.parquet", pa.table({
        "a": pa.array([{"child": 7}], type=pa.struct([pa.field("child", pa.int32())])),
    }))
    error = env.add_files_error(env.table_path("data/import", "group.parquet"), allow_missing_columns=1)
    assert "is a group or repeated in the file, but the primitive 'int'" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_checks_existing_name_mapping(started_cluster_iceberg_with_spark, storage_type):
    """A file without field ids is read through the default name mapping of the table, which is kept as is. If it does
    not list the current name of a column for its field id, other readers cannot find the column, so the file is rejected."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_name_mapping",
        schema="(a Nullable(Int32))",
    )

    def set_stale_mapping(metadata):
        metadata.setdefault("properties", {})["schema.name-mapping.default"] = json.dumps(
            [{"field-id": 1, "names": ["old_a"]}])

    patch_metadata(env, set_stale_mapping)

    env.write_parquet_arrow("data/import", "no_ids.parquet", pa.table({"a": pa.array([7], type=pa.int32())}))
    error = env.add_files_error(env.table_path("data/import", "no_ids.parquet"))
    assert "schema.name-mapping.default" in error and "field ids" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_resolves_columns_through_name_mapping_aliases(started_cluster_iceberg_with_spark, storage_type):
    """A reader finds a column without a field id by any of the names that the name mapping lists for the field, so a
    column written under a former name is the table column: its partition value is derived from it rather than NULL, and
    a reader that prunes by the partition keeps the file. The mapping of a table is kept as is, and a mapping that lists
    one name for two fields is ambiguous to readers and rejected."""
    cluster = started_cluster_iceberg_with_spark
    env = AddFilesTestEnv(
        cluster, storage_type, "test_add_mapping_alias",
        schema="(a Nullable(Int32))", partition_by="icebergTruncate(10, a)",
    )

    def add_alias(metadata):
        metadata.setdefault("properties", {})["schema.name-mapping.default"] = json.dumps(
            [{"field-id": 1, "names": ["a", "old_a"]}])

    patch_metadata(env, add_alias)
    env.write_parquet_arrow("data/import", "old_name.parquet", pa.table({"old_a": pa.array([7], type=pa.int32())}))
    assert env.add_files(env.table_path("data/import", "old_name.parquet"))["files_registered"] == 1

    local_dir, metadata = download_for_spark(cluster, storage_type, env.table_name)
    assert name_mapping_of(metadata) == {1: ["a", "old_a"]}
    table = cluster.spark_session.read.format("iceberg").load(local_dir)
    assert [row["a"] for row in table.collect()] == [7]
    assert [row["a"] for row in table.filter("a = 7").collect()] == [7]

    def add_ambiguous_alias(metadata):
        metadata["properties"]["schema.name-mapping.default"] = json.dumps(
            [{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["b", "a"]}])

    patch_metadata(env, add_ambiguous_alias)
    env.write_parquet_arrow("data/import", "other.parquet", pa.table({"a": pa.array([8], type=pa.int32())}))
    error = env.add_files_error(env.table_path("data/import", "other.parquet"))
    assert "lists the name 'a' for more than one field" in error, f"got {error}"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_mixed_field_ids(started_cluster_iceberg_with_spark, storage_type):
    """Readers use the name mapping only for a file in which no column has a field id. A column without one, in a file
    with field ids, is not read by its mapped name, so registering its values and partition would make pruning skip
    rows that the reader returns as NULL."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_mixed_ids",
        schema="(a Nullable(Int32), b Nullable(Int32))", partition_by="icebergTruncate(10, a)",
    )

    def add_alias(metadata):
        metadata.setdefault("properties", {})["schema.name-mapping.default"] = json.dumps(
            [{"field-id": 1, "names": ["a", "old_a"]}, {"field-id": 2, "names": ["b"]}])

    patch_metadata(env, add_alias)
    schema = pa.schema([
        pa.field("old_a", pa.int32()),
        pa.field("b", pa.int32(), metadata={b"PARQUET:field_id": b"2"}),
    ])
    env.write_parquet_arrow(
        "data/import", "mixed.parquet",
        pa.table({"old_a": pa.array([7], type=pa.int32()), "b": pa.array([8], type=pa.int32())}, schema=schema))
    error = env.add_files_error(env.table_path("data/import", "mixed.parquet"))
    assert "has no field id, but other columns of the file have field ids" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_ignores_extra_column_without_field_id(started_cluster_iceberg_with_spark, storage_type):
    """A reader of a file with field ids finds the table columns by id and ignores a column that is not in the table,
    with or without an id. So the name mapping of the table, here a stale one, does not have to resolve such a file."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_extra_no_id",
        schema="(a Nullable(Int32))",
    )

    def set_stale_mapping(metadata):
        metadata.setdefault("properties", {})["schema.name-mapping.default"] = json.dumps(
            [{"field-id": 1, "names": ["old_a"]}])

    patch_metadata(env, set_stale_mapping)
    schema = pa.schema([
        pa.field("a", pa.int32(), metadata={b"PARQUET:field_id": b"1"}),
        pa.field("debug", pa.int32()),
    ])
    env.write_parquet_arrow(
        "data/import", "extra.parquet",
        pa.table({"a": pa.array([7], type=pa.int32()), "debug": pa.array([1], type=pa.int32())}, schema=schema))
    assert env.add_files(env.table_path("data/import", "extra.parquet"))["files_registered"] == 1
    assert env.query(f"SELECT a FROM {env.table_name}") == "7\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_required_field_of_optional_struct(started_cluster_iceberg_with_spark, storage_type):
    """A required field of an optional struct must have a value wherever the struct has one. The null counts of its
    column do not tell its nulls from the nulls of the struct, so a file proves it with a `REQUIRED` column, or with no
    nulls at all; a present struct that lacks the column has no value for it."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_optional_struct",
        schema="(id Int32, s Tuple(a Int32))",
    )

    def make_struct_optional(metadata):
        for schema in metadata["schemas"]:
            for field in schema["fields"]:
                if field["name"] == "s":
                    field["required"] = False

    patch_metadata(env, make_struct_optional)

    nullable_field = pa.schema([
        pa.field("id", pa.int32(), nullable=False),
        pa.field("s", pa.struct([pa.field("a", pa.int32())])),
    ])
    env.write_parquet_arrow(
        "data/import", "null_field.parquet",
        pa.Table.from_pylist([{"id": 1, "s": {"a": None}}], schema=nullable_field))
    error = env.add_files_error(env.table_path("data/import", "null_field.parquet"))
    assert "'s.a'" in error and "may contain nulls in it" in error, f"got {error}"

    env.write_parquet_arrow(
        "data/import", "null_struct.parquet",
        pa.Table.from_pylist([{"id": 1, "s": {"a": 4}}, {"id": 2, "s": None}], schema=nullable_field))
    error = env.add_files_error(env.table_path("data/import", "null_struct.parquet"))
    assert "'s.a'" in error and "may contain nulls in it" in error, f"got {error}"

    without_field = pa.schema([
        pa.field("id", pa.int32(), nullable=False),
        pa.field("s", pa.struct([pa.field("b", pa.int32())])),
    ])
    env.write_parquet_arrow(
        "data/import", "without_field.parquet",
        pa.Table.from_pylist([{"id": 1, "s": {"b": 4}}], schema=without_field))
    error = env.add_files_error(env.table_path("data/import", "without_field.parquet"), allow_missing_columns=1)
    assert "lacks column 's.a', which is required" in error, f"got {error}"
    assert env.count() == 0

    required_field = pa.schema([
        pa.field("id", pa.int32(), nullable=False),
        pa.field("s", pa.struct([pa.field("a", pa.int32(), nullable=False)])),
    ])
    env.write_parquet_arrow(
        "data/import", "required_field.parquet",
        pa.Table.from_pylist([{"id": 3, "s": {"a": 5}}, {"id": 4, "s": None}], schema=required_field))
    assert env.add_files(env.table_path("data/import", "required_field.parquet"))["files_registered"] == 1
    env.write_parquet_arrow(
        "data/import", "no_nulls.parquet",
        pa.Table.from_pylist([{"id": 5, "s": {"a": 6}}], schema=nullable_field))
    assert env.add_files(env.table_path("data/import", "no_nulls.parquet"))["files_registered"] == 1
    assert env.query(f"SELECT id FROM {env.table_name} ORDER BY id") == "3\n4\n5\n"


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_rejects_duplicate_columns(started_cluster_iceberg_with_spark, storage_type):
    """Two columns of a file with one name are ambiguous to readers, so the file is rejected."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_duplicate_columns",
        schema="(a Nullable(Int32))",
    )
    env.write_parquet_arrow("data/import", "duplicate.parquet", pa.Table.from_arrays(
        [pa.array([7], type=pa.int32()), pa.array([8], type=pa.int32())], names=["a", "a"]))
    error = env.add_files_error(env.table_path("data/import", "duplicate.parquet"))
    assert "more than one column 'a'" in error, f"got {error}"
    assert env.count() == 0


@pytest.mark.parametrize("storage_type", ["local"])
def test_add_files_dotted_column_name_is_not_a_nested_column(started_cluster_iceberg_with_spark, storage_type):
    """A leaf `a` of a struct `s` has the column path `s.a`, like a top-level column that is named `s.a`. They are
    different columns, so the file does not have the column of the table."""
    env = AddFilesTestEnv(
        started_cluster_iceberg_with_spark, storage_type, "test_add_dotted_name",
        schema="(`s.a` Nullable(Int32))",
    )
    env.write_parquet_arrow("data/import", "nested.parquet", pa.table({
        "s": pa.array([{"a": 7}], type=pa.struct([pa.field("a", pa.int32())])),
    }))
    error = env.add_files_error(env.table_path("data/import", "nested.parquet"))
    assert "lacks column 's.a'" in error, f"got {error}"
    assert env.count() == 0
