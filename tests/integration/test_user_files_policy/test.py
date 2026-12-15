# pylint: disable=unused-argument
# pylint: disable=redefined-outer-name

import concurrent.futures
import os
import threading
import time
import uuid

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node_local = cluster.add_instance(
    "node_local",
    main_configs=[
        "configs/config.d/storage_configuration.xml",
        "configs/config.d/enable_read_write_grants.xml",
    ],
    tmpfs=[
        "/test_user_files_disk1:size=100M",
    ],
)

node_s3 = cluster.add_instance(
    "node_s3",
    main_configs=["configs/config.d/remote_storage_configuration.xml"],
    with_minio=True,
    # The restart test needs to stop and start the server.
    stay_alive=True,
)

# This node sets `user_files_path` to a directory inside the disk of `user_files_policy`
# whose counterpart in the local filesystem is unusable (see the sub path test below).
node_sub_path = cluster.add_instance(
    "node_sub_path",
    main_configs=["configs/config.d/storage_configuration_sub_path.xml"],
    tmpfs=[
        "/test_user_files_disk_sub_path:size=100M",
    ],
)

# This node backs `user_files_policy` with a local `DiskEncrypted`. It is not remote, so a
# guard that tested only `disk->isRemote()` would (incorrectly) accept it; the bytes at the
# backing path are ciphertext, so local-only consumers that bypass `IDisk` must fail closed.
# The `FileLog` test writes a stored table definition into the metadata directory through the
# local filesystem, so the database metadata must stay on the local disk.
node_encrypted = cluster.add_instance(
    "node_encrypted",
    main_configs=["configs/config.d/storage_configuration_encrypted.xml"],
    with_remote_database_disk=False,
    tmpfs=[
        "/test_user_files_disk_encrypted_backing:size=100M",
    ],
)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_local_read_file_from_disk():
    """Test that `file` function can read files from the configured disk."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'hello from disk1' > /test_user_files_disk1/test1.csv",
        ]
    )

    result = node_local.query("SELECT * FROM file('test1.csv', 'CSV', 'x String')")
    assert result.strip() == "hello from disk1"


def test_local_glob_pattern():
    """Test that glob patterns match files on the configured disk."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo '1' > /test_user_files_disk1/glob_test_a.csv",
        ]
    )
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo '2' > /test_user_files_disk1/glob_test_b.csv",
        ]
    )

    result = node_local.query(
        "SELECT * FROM file('glob_test_*.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2"


def test_local_absolute_path_on_disk():
    """Test that absolute paths under the configured disk root are accepted."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'abs1' > /test_user_files_disk1/abs_test.csv",
        ]
    )

    result = node_local.query(
        "SELECT * FROM file('/test_user_files_disk1/abs_test.csv', 'CSV', 'x String')"
    )
    assert result.strip() == "abs1"

    # A redundant separator after the disk root names the same file, as it does without a policy.
    result = node_local.query(
        "SELECT * FROM file('/test_user_files_disk1//abs_test.csv', 'CSV', 'x String')"
    )
    assert result.strip() == "abs1"


def test_local_absolute_path_outside_disks_rejected():
    """Test that absolute paths outside the policy's disks are rejected."""
    with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|not inside"):
        node_local.query(
            "SELECT * FROM file('/etc/passwd', 'CSV', 'x String')"
        )


def test_local_absolute_path_equal_to_disk_root():
    """An absolute path equal to the disk root (with or without trailing slash)
    must resolve to the disk root itself, not be rejected as an outside path."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'root_match' > /test_user_files_disk1/root_match.csv",
        ]
    )

    # With trailing slash: directory listing should expand to the file inside.
    result = node_local.query(
        "SELECT * FROM file('/test_user_files_disk1/', 'CSV', 'x String') WHERE x = 'root_match'"
    )
    assert result.strip() == "root_match"

    # Without trailing slash: same behavior expected.
    result = node_local.query(
        "SELECT * FROM file('/test_user_files_disk1', 'CSV', 'x String') WHERE x = 'root_match'"
    )
    assert result.strip() == "root_match"


@pytest.mark.parametrize(
    "path",
    [
        "../../etc/passwd",
        "foo/../../../etc/passwd",
        "./../../etc/passwd",
        "/test_user_files_disk1/../../../etc/passwd",
    ],
)
def test_local_path_traversal_rejected(path):
    """Test that disk-relative '..' traversal is rejected (does not escape the disk root)."""
    with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|escapes"):
        node_local.query(
            f"SELECT * FROM file('{path}', 'CSV', 'x String')"
        )


def test_local_symlink_escape_rejected():
    """An in-root symlink pointing outside the disk root must not be followed.

    Lexical normalization alone (`..` rejection) does not catch this case: the
    symlink target is resolved by the local filesystem at I/O time, so a path
    like `escape_link/passwd` would otherwise read `/etc/passwd` even though
    every component looks valid.
    """
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "ln -snf /etc /test_user_files_disk1/escape_link",
        ]
    )
    try:
        with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|outside"):
            node_local.query(
                "SELECT * FROM file('escape_link/passwd', 'CSV', 'x String')"
            )
        with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|outside"):
            node_local.query(
                "SELECT * FROM file('/test_user_files_disk1/escape_link/passwd', 'CSV', 'x String')"
            )
        # Glob with an in-root symlink prefix must also fail closed - otherwise
        # the iteration would call `iterateDirectory`/`getFileSize` on entries
        # outside the disk root and merely drop matches in a post-filter,
        # leaking metadata about files like `/etc/*` even when the query
        # returns no rows.
        result = node_local.query_and_get_error(
            "SELECT * FROM file('escape_link/*', 'CSV', 'x String')"
        )
        assert "DATABASE_ACCESS_DENIED" in result or "FILE_DOESNT_EXIST" in result
    finally:
        node_local.exec_in_container(
            ["bash", "-c", "rm -f /test_user_files_disk1/escape_link"]
        )


def test_local_scalar_file_function():
    """The scalar `file(path)` function has its own `user_files_policy` branch in
    `FunctionFile`, separate from the `file` table function / `StorageFile`. Cover
    a success case, the symlink-escape rejection, and the optional-default fallback
    so a regression in that branch is caught."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo -n 'scalar contents' > /test_user_files_disk1/scalar_test.txt",
        ]
    )

    # Success: relative path resolves through the configured disk.
    assert node_local.query("SELECT file('scalar_test.txt')").strip() == "scalar contents"

    # Absolute path equal to the disk-rooted file resolves the same way.
    assert (
        node_local.query("SELECT file('/test_user_files_disk1/scalar_test.txt')").strip()
        == "scalar contents"
    )

    # `..` traversal is rejected lexically.
    with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|escapes"):
        node_local.query("SELECT file('../../etc/passwd')")

    # In-root symlink pointing outside the disk root is blocked by the symlink-aware check.
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "ln -snf /etc /test_user_files_disk1/scalar_escape_link",
        ]
    )
    try:
        with pytest.raises(Exception, match="DATABASE_ACCESS_DENIED|outside"):
            node_local.query("SELECT file('scalar_escape_link/passwd')")
    finally:
        node_local.exec_in_container(
            ["bash", "-c", "rm -f /test_user_files_disk1/scalar_escape_link"]
        )

    # Optional default is returned on failure instead of throwing.
    result = node_local.query("SELECT file('nonexistent_scalar.txt', 'fallback')")
    assert result.strip() == "fallback"


def test_local_scalar_file_missing_reports_file_doesnt_exist():
    """A single-argument `file(path)` for an in-bounds path that simply does not exist must
    surface the natural missing-file error (`FILE_DOESNT_EXIST`), not `DATABASE_ACCESS_DENIED`.

    Regression for the `user_files_policy` branch of `FunctionFile`: it used to probe the disks
    with `existsFile` to pick which disk owns the request. Once `setUserFilesPolicy` began to
    require a single-disk volume that probe no longer routed anything, but it turned every missing
    in-bounds file into a misleading access-denied error. The disk is now selected directly after
    the containment check so `readFile` reports the real backend error."""
    err = node_local.query_and_get_error("SELECT file('definitely_missing_scalar.txt')")
    assert "FILE_DOESNT_EXIST" in err or "does not exist" in err, err
    assert "DATABASE_ACCESS_DENIED" not in err, err


def test_local_insert_into_file():
    """Test that writing files uses the first disk by default."""
    node_local.query(
        "INSERT INTO FUNCTION file('write_test.csv', 'CSV', 'x UInt64') SELECT 42"
    )

    result = node_local.query(
        "SELECT * FROM file('write_test.csv', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "42"

    # Verify the file was written to the first disk
    output = node_local.exec_in_container(
        ["bash", "-c", "cat /test_user_files_disk1/write_test.csv"]
    )
    assert "42" in output


def test_s3_write_and_read():
    """Test that file() function can write to and read from an S3-backed disk."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_test.csv', 'CSV', 'x UInt64') SELECT 123"
    )

    result = node_s3.query("SELECT * FROM file('s3_test.csv', 'CSV', 'x UInt64')")
    assert result.strip() == "123"


def test_s3_write_and_read_multiple_rows():
    """Test writing and reading multiple rows via S3-backed disk."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_multi.csv', 'CSV', 'x UInt64, y String') "
        "SELECT number, toString(number) FROM numbers(10)"
    )

    result = node_s3.query(
        "SELECT count() FROM file('s3_multi.csv', 'CSV', 'x UInt64, y String')"
    )
    assert result.strip() == "10"


def test_s3_read_nonexistent_file():
    """Test that reading a non-existent file from S3 produces an error."""
    with pytest.raises(Exception, match="FILE_DOESNT_EXIST|Cannot stat|doesn't exist"):
        node_s3.query(
            "SELECT * FROM file('nonexistent_file_12345.csv', 'CSV', 'x UInt64')"
        )


def test_s3_glob_pattern():
    """Test glob patterns on S3-backed disk."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_glob_a.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_glob_b.csv', 'CSV', 'x UInt64') SELECT 2"
    )

    result = node_s3.query(
        "SELECT * FROM file('s3_glob_*.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2"


def test_s3_path_virtual_column_round_trips():
    """On an `s3_plain` disk the disk root is a relative object-key prefix. `_path` must expose
    the disk-relative path, so that feeding it back into `file` addresses the same file instead
    of `<disk_root>/<disk_path>/<relative>`."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_path_round_trip.csv', 'CSV', 'x UInt64') SELECT 42"
    )
    path = node_s3.query(
        "SELECT _path FROM file('s3_path_round_trip.csv', 'CSV', 'x UInt64')"
    ).strip()
    assert path == "s3_path_round_trip.csv", path
    assert (
        node_s3.query(f"SELECT * FROM file('{path}', 'CSV', 'x UInt64')").strip() == "42"
    )


def test_s3_path_filter_and_hive_partitioning_use_visible_path():
    """The `_path` prefilter and hive partitioning must see the same user-visible path as the
    `_path` column, not the internal `<disk_path>/<relative>` form of a relative-root disk."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_path_filter_a.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_path_filter_b.csv', 'CSV', 'x UInt64') SELECT 2"
    )
    assert (
        node_s3.query(
            "SELECT x FROM file('s3_path_filter_*.csv', 'CSV', 'x UInt64') "
            "WHERE _path = 's3_path_filter_a.csv'"
        ).strip()
        == "1"
    )

    node_s3.query(
        "INSERT INTO FUNCTION file('s3_hive/k=v1/data.csv', 'CSV', 'x UInt64') SELECT 10"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_hive/k=v2/data.csv', 'CSV', 'x UInt64') SELECT 20"
    )
    settings = "SETTINGS use_hive_partitioning = 1"
    assert (
        node_s3.query(
            f"SELECT k, x FROM file('s3_hive/*/data.csv', 'CSV', 'x UInt64') ORDER BY x {settings}"
        )
        == "v1\t10\nv2\t20\n"
    )
    assert (
        node_s3.query(
            f"SELECT x FROM file('s3_hive/*/data.csv', 'CSV', 'x UInt64') WHERE k = 'v2' {settings}"
        ).strip()
        == "20"
    )
    # Schema inference in the `file` table function must also derive hive columns from the
    # visible path: the disk root `.../tenant=a/` must not add a `tenant` column.
    description = node_s3.query(
        f"DESCRIBE TABLE file('s3_hive/k=v1/data.csv', 'CSV') {settings}"
    )
    assert [line.split("\t")[0] for line in description.splitlines()] == ["c1", "k"]



def test_s3_hive_partitioning_defaults_use_visible_path():
    """A `DEFAULT` expression that reads a hive partition column must parse the user-visible path,
    like a direct read of that column. The internal path of the relative-root disk also contains
    the `tenant=a/` of the disk root, so parsing it would see a duplicate `tenant` key."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_hive_defaults/tenant=b/data.csv', 'CSVWithNames', 'x UInt64') "
        "SELECT 1 SETTINGS engine_file_truncate_on_insert = 1"
    )
    structure = "x UInt64, tenant String, y String DEFAULT tenant"
    settings = "SETTINGS use_hive_partitioning = 1, input_format_defaults_for_omitted_fields = 1"
    for column in ["tenant", "y"]:
        assert (
            node_s3.query(
                f"SELECT {column} FROM file('s3_hive_defaults/tenant=b/data.csv', 'CSVWithNames', "
                f"'{structure}') {settings}"
            ).strip()
            == "b"
        )


def test_local_embedded_nul_rejected():
    """The containment checks see the whole path, while a local disk opens it through libc,
    which stops at the first NUL. Both the `file` table function and the scalar `file` must
    reject such a path instead of reading the file named by the prefix before the NUL."""
    node_local.exec_in_container(
        ["bash", "-c", "mkdir -p /test_user_files_disk1/nul_dir && echo 1 > /test_user_files_disk1/nul_dir/a.csv"]
    )
    err = node_local.query_and_get_error(
        "SELECT * FROM file(concat('nul_dir/a.csv', char(0), '/junk'), 'CSV', 'x UInt64')"
    )
    assert "embedded NUL" in err, err
    err = node_local.query_and_get_error(
        "SELECT file(concat('nul_dir/a.csv', char(0), '/junk'))"
    )
    assert "embedded NUL" in err, err
    err = node_local.query_and_get_error(
        "SELECT count() FROM filesystem(concat('nul_dir', char(0), '/junk'))"
    )
    assert "DATABASE_ACCESS_DENIED" in err, err


def test_local_time_virtual_column():
    """Test that _time virtual column returns a real timestamp for disk-backed files."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'mtime_test' > /test_user_files_disk1/mtime_test.csv",
        ]
    )

    result = node_local.query(
        "SELECT _time > toDateTime('2000-01-01') "
        "FROM file('mtime_test.csv', 'CSV', 'x String')"
    )
    assert result.strip() == "1"


def test_s3_time_virtual_column():
    """Same as above but for S3-backed disk (covers the DiskObjectStorage path)."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_mtime.csv', 'CSV', 'x UInt64') SELECT 7"
    )
    result = node_s3.query(
        "SELECT _time > toDateTime('2000-01-01') "
        "FROM file('s3_mtime.csv', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "1"


def test_local_time_virtual_column_matches_exact_mtime():
    """`_time` must be the file's real last-modified time as reported by `IDisk`.

    The weaker "is it after year 2000" checks above would still pass if the metadata
    path regressed to some unrelated timestamp, so pin an exact value here.
    """
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'exact_mtime_test' > /test_user_files_disk1/exact_mtime_test.csv && "
            "touch -d '2020-03-04 05:06:07 UTC' /test_user_files_disk1/exact_mtime_test.csv",
        ]
    )

    result = node_local.query(
        "SELECT _time = toDateTime('2020-03-04 05:06:07', 'UTC') "
        "FROM file('exact_mtime_test.csv', 'CSV', 'x String')"
    )
    assert result.strip() == "1"


def test_s3_time_virtual_column_tracks_the_object():
    """On a remote disk `_time` comes from `disk->getLastModified`; check it is the
    object's own modification time as reported by the object storage, that it does not
    change between reads of an unchanged object, and that it follows a rewrite."""
    key = "data/disks/user_files/tenant=a/files/s3_mtime_tracked.csv"

    def object_mtime():
        return int(
            cluster.minio_client.stat_object(cluster.minio_bucket, key)
            .last_modified.timestamp()
        )

    def time_column():
        return int(
            node_s3.query(
                "SELECT toUnixTimestamp(_time) "
                "FROM file('s3_mtime_tracked.csv', 'CSV', 'x UInt64')"
            ).strip()
        )

    node_s3.query(
        "INSERT INTO FUNCTION file('s3_mtime_tracked.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    first = time_column()
    assert first == object_mtime()

    # An implementation that reports the current time would return a later value here.
    time.sleep(2)
    assert time_column() == first

    node_s3.query(
        "INSERT INTO FUNCTION file('s3_mtime_tracked.csv', 'CSV', 'x UInt64') "
        "SELECT 2 SETTINGS engine_file_truncate_on_insert = 1"
    )
    second = time_column()
    assert second == object_mtime()
    assert second >= first


def test_local_insert_appends_to_existing_file():
    """Append-capable formats (CSV/TSV) must not silently overwrite an existing file."""
    node_local.query(
        "INSERT INTO FUNCTION file('append_test.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_local.query(
        "INSERT INTO FUNCTION file('append_test.csv', 'CSV', 'x UInt64') SELECT 2"
    )

    result = node_local.query(
        "SELECT count() FROM file('append_test.csv', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "2"


def test_local_insert_truncate_on_insert():
    """`engine_file_truncate_on_insert=1` must overwrite existing data."""
    node_local.query(
        "INSERT INTO FUNCTION file('truncate_test.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_local.query(
        "INSERT INTO FUNCTION file('truncate_test.csv', 'CSV', 'x UInt64') SELECT 2 "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )

    result = node_local.query(
        "SELECT * FROM file('truncate_test.csv', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "2"


def test_local_schema_inference_from_disk():
    """Schema inference must read through `IDisk` so it works for non-local backends.

    Without disk-aware schema inference, `ReadBufferFromFileIterator` falls back to
    `stat`/`ReadBufferFromFile` on the absolute disk path, which fails for object
    storage. The local case still exercises the disk-aware code path because
    `user_files_policy` is configured.
    """
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo -e 'a,b\\n1,foo\\n2,bar' > /test_user_files_disk1/infer.csv",
        ]
    )

    result = node_local.query(
        "SELECT count() FROM file('infer.csv', 'CSVWithNames')"
    )
    assert result.strip() == "2"


def test_s3_schema_inference_from_disk():
    """Same as above for the S3-backed disk: schema inference must go through `IDisk`."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_infer.csv', 'CSVWithNames', 'a UInt64, b String') "
        "SELECT number, toString(number) FROM numbers(3)"
    )
    result = node_s3.query(
        "SELECT count() FROM file('s3_infer.csv', 'CSVWithNames')"
    )
    assert result.strip() == "3"


def test_s3_schema_inference_for_table_function_metadata():
    """Metadata and automatic-format inference for `file` must keep the policy
    volume, because neither path can use host-local `stat` for an S3 object."""
    node_s3.query(
        "INSERT INTO FUNCTION file('s3_infer_metadata', 'CSVWithNames', 'a UInt64, b String') "
        "SELECT number, toString(number) FROM numbers(3)"
    )

    describe = node_s3.query("DESCRIBE TABLE file('s3_infer_metadata', 'CSVWithNames')")
    assert "a\t" in describe, describe
    assert "b\t" in describe, describe

    result = node_s3.query(
        "SELECT count() FROM file('s3_infer_metadata', 'auto', 'a UInt64, b String')"
    )
    assert result.strip() == "3", result


def test_local_partitioned_insert_rejected():
    """`INSERT ... PARTITION BY` must be rejected with a clear error under user_files_policy
    until disk-aware partitioned writes are implemented (silent fall-through to the local
    filesystem would bypass the configured backend)."""
    with pytest.raises(Exception, match="NOT_IMPLEMENTED|not supported with user_files_policy"):
        node_local.query(
            "INSERT INTO FUNCTION file('part_{_partition_id}.csv', 'CSV', 'x UInt64') "
            "PARTITION BY x SELECT number FROM numbers(3)"
        )


def test_local_partitioned_insert_rejected_when_glob_target_exists():
    """The partitioned-write rejection must not be bypassable by a pre-existing file.

    Regression for `getPathsListOnDisk`: it expanded `{_partition_id}` as an ordinary
    `{...}` enum glob (to the literal `_partition_id`) before the write-side rejection saw
    it. If a file matching that expansion (`part__partition_id.csv`) already existed on the
    disk, the pattern resolved to that single literal file, so `path_for_partitioned_write`
    no longer contained the wildcard, `INSERT ... PARTITION BY` was no longer recognized as a
    partitioned write, and all data was silently written into the wrong file instead of
    throwing the intended unsupported-mode exception."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            # The literal name that `{_partition_id}` expands to.
            "echo 'preexisting' > /test_user_files_disk1/part__partition_id.csv",
        ]
    )

    with pytest.raises(Exception, match="NOT_IMPLEMENTED|not supported with user_files_policy"):
        node_local.query(
            "INSERT INTO FUNCTION file('part_{_partition_id}.csv', 'CSV', 'x UInt64') "
            "PARTITION BY x SELECT number FROM numbers(3)"
        )

    # The pre-existing file must be untouched: with the bug it would have been overwritten
    # with the inserted rows (0, 1, 2) instead of the query being rejected.
    output = node_local.exec_in_container(
        ["bash", "-c", "cat /test_user_files_disk1/part__partition_id.csv"]
    )
    assert output.strip() == "preexisting", output


def test_local_truncate_table_routes_through_disk():
    """`TRUNCATE TABLE` for `File` engine must route through `IDisk` so it actually
    empties the underlying file. Without disk-aware truncation, `fs::exists`/`::truncate`
    on the absolute disk path would silently no-op for non-local backends (and even for
    local disks, this exercises the disk-routing path used for object storage)."""
    node_local.query("DROP TABLE IF EXISTS truncate_routed")
    node_local.query(
        "CREATE TABLE truncate_routed (x UInt64) ENGINE = File(CSV, 'truncate_routed.csv')"
    )
    node_local.query("INSERT INTO truncate_routed VALUES (1), (2), (3)")
    assert node_local.query("SELECT count() FROM truncate_routed").strip() == "3"

    node_local.query("TRUNCATE TABLE truncate_routed")
    assert node_local.query("SELECT count() FROM truncate_routed").strip() == "0"
    node_local.query("DROP TABLE truncate_routed")


def test_s3_truncate_table_routes_through_disk():
    """Same as above for the S3-backed disk: `TRUNCATE TABLE` must remove the
    underlying object instead of relying on local `fs::exists`/`::truncate`,
    which would silently no-op against an object-storage backend."""
    node_s3.query("DROP TABLE IF EXISTS s3_truncate_routed")
    node_s3.query(
        "CREATE TABLE s3_truncate_routed (x UInt64) ENGINE = File(CSV, 's3_truncate_routed.csv')"
    )
    node_s3.query("INSERT INTO s3_truncate_routed VALUES (10), (20)")
    assert node_s3.query("SELECT count() FROM s3_truncate_routed").strip() == "2"

    node_s3.query("TRUNCATE TABLE s3_truncate_routed")
    assert node_s3.query("SELECT count() FROM s3_truncate_routed").strip() == "0"
    node_s3.query("DROP TABLE s3_truncate_routed")


def test_s3_file_table_function_array_routes_through_disk():
    """The array form of `file` must preserve the policy volume while combining
    its individual sources, so each path is read through `IDisk`."""
    node_s3.query(
        "INSERT INTO FUNCTION file('array_source_1.csv', 'CSV', 'x UInt64') VALUES (1)"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('array_source_2.csv', 'CSV', 'x UInt64') VALUES (2)"
    )

    result = node_s3.query(
        "SELECT x FROM file(['array_source_1.csv', 'array_source_2.csv'], 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result == "1\n2\n", result


def test_local_filesystem_database():
    """The `Filesystem` database engine must resolve a relative path against the
    configured `user_files_policy` disk root and read tables through `IDisk`."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "mkdir -p /test_user_files_disk1/fsdb && echo '42' > /test_user_files_disk1/fsdb/t.csv",
        ]
    )
    node_local.query("DROP DATABASE IF EXISTS test_fs_db")
    node_local.query("CREATE DATABASE test_fs_db ENGINE = Filesystem('fsdb')")
    assert node_local.query("SELECT * FROM test_fs_db.`t.csv`").strip() == "42"
    # `SHOW CREATE DATABASE` uses the disk-relative path, so that replaying it on another
    # server selects the root of that server's own policy instead of this mount point.
    show_create = node_local.query("SHOW CREATE DATABASE test_fs_db").replace("\\'", "'")
    assert "Filesystem('fsdb')" in show_create, show_create
    node_local.query("DROP DATABASE test_fs_db")


def test_s3_filesystem_database():
    """Same for the S3-backed disk: a relative `Filesystem` database path must keep
    the disk-root prefix so `splitUserFilesAbsolutePath` matches, instead of being
    mangled into a host-absolute path by `fs::absolute` (which would make valid
    directories on the disk look missing)."""
    node_s3.query(
        "INSERT INTO FUNCTION file('fsdb_s3/t.csv', 'CSV', 'x UInt64') SELECT 42"
    )
    node_s3.query("DROP DATABASE IF EXISTS test_fs_db_s3")
    node_s3.query("CREATE DATABASE test_fs_db_s3 ENGINE = Filesystem('fsdb_s3')")
    assert node_s3.query("SELECT * FROM test_fs_db_s3.`t.csv`").strip() == "42"
    node_s3.query("DROP DATABASE test_fs_db_s3")


def test_s3_filesystem_database_survives_restart():
    """Database metadata preserves the original user input of `CREATE DATABASE`, so on
    reload the constructor sees the same relative path again and must resolve it against
    the disk root exactly as it did at creation time, keeping the database loadable and
    pointing at the same directory after a restart."""
    node_s3.query(
        "INSERT INTO FUNCTION file('fsdb_s3_restart/t.csv', 'CSV', 'x UInt64') SELECT 42"
    )
    node_s3.query("DROP DATABASE IF EXISTS test_fs_db_s3_restart")
    node_s3.query(
        "CREATE DATABASE test_fs_db_s3_restart ENGINE = Filesystem('fsdb_s3_restart')"
    )
    assert (
        node_s3.query("SELECT * FROM test_fs_db_s3_restart.`t.csv`").strip() == "42"
    )

    node_s3.restart_clickhouse()

    assert (
        node_s3.query("SELECT * FROM test_fs_db_s3_restart.`t.csv`").strip() == "42"
    )
    node_s3.query("DROP DATABASE test_fs_db_s3_restart")


def test_s3_relative_path_starting_with_disk_root_prefix():
    """A relative `file()` path that begins with the s3_plain disk's own key prefix
    (as reported by `system.disks`) must be treated as a genuine relative path under
    the disk root - not mistaken for an already-disk-qualified path and silently
    stripped down to a different object at the disk root.

    Regression for the path-resolution ambiguity in `getPathsListOnDisk`: for an
    object-storage disk `disk->getPath()` is itself a relative object-key prefix, so a
    user path like `<prefix>/nested.csv` is a valid relative object name. Previously
    the leading prefix was stripped, so a write to `<prefix>/nested.csv` and a read of
    the short `nested.csv` would hit the *same* object, which could silently read the
    wrong object or overwrite unrelated data."""
    disk_path = node_s3.query(
        "SELECT path FROM system.disks WHERE name = 'disk_s3_plain'"
    ).strip()
    # The bug premise only holds when the disk root is a relative key prefix.
    assert disk_path, "disk_s3_plain has no path"
    assert not disk_path.startswith("/"), f"unexpected absolute disk path: {disk_path}"

    long_rel = disk_path.rstrip("/") + "/prefix_collision.csv"

    # Write a row through the long relative path (which begins with the disk prefix).
    node_s3.query(
        f"INSERT INTO FUNCTION file('{long_rel}', 'CSV', 'x UInt64') SELECT 777"
    )

    # The long relative path must round-trip to the same row.
    assert (
        node_s3.query(f"SELECT * FROM file('{long_rel}', 'CSV', 'x UInt64')").strip()
        == "777"
    )

    # The short path is a *different* object at the disk root and must not exist.
    # With the bug, the long path was stripped to the short one, so this read would
    # have returned 777 instead of failing.
    short_read = node_s3.query_and_get_error(
        "SELECT * FROM file('prefix_collision.csv', 'CSV', 'x UInt64')"
    )
    assert (
        "FILE_DOESNT_EXIST" in short_read
        or "Cannot stat" in short_read
        or "doesn't exist" in short_read
    ), short_read


def test_s3_filesystem_database_relative_path_starting_with_disk_root_prefix():
    """Mirrors `test_s3_relative_path_starting_with_disk_root_prefix` for the
    `Filesystem` database engine: a relative database path that begins with the
    s3_plain disk's own key prefix must resolve under the disk root, i.e.
    `CREATE DATABASE db ENGINE = Filesystem('<prefix>/nested')` names
    `<prefix>/<prefix>/nested`.

    Regression for the relative-prefix ambiguity in the `DatabaseFilesystem`
    constructor: previously such input was mistaken for an already-disk-qualified
    metadata path and left unchanged, so the database silently pointed at the
    *different* directory `<prefix>/nested` at the disk root."""
    disk_path = node_s3.query(
        "SELECT path FROM system.disks WHERE name = 'disk_s3_plain'"
    ).strip()
    # The bug premise only holds when the disk root is a relative key prefix.
    assert disk_path, "disk_s3_plain has no path"
    assert not disk_path.startswith("/"), f"unexpected absolute disk path: {disk_path}"

    long_rel_dir = disk_path.rstrip("/") + "/prefix_db_collision"
    # The disk prefix contains a `key=value` segment (see `remote_storage_configuration.xml`)
    # which is part of the user-visible path here, so the reads below disable hive partitioning.

    # The directory the database must point at: <disk_root>/<prefix>/prefix_db_collision.
    node_s3.query(
        f"INSERT INTO FUNCTION file('{long_rel_dir}/t.csv', 'CSV', 'x UInt64') SELECT 777"
    )
    # Decoy directory at the disk root: <disk_root>/prefix_db_collision. With the bug,
    # the database was silently retargeted here and this read would return 888.
    node_s3.query(
        "INSERT INTO FUNCTION file('prefix_db_collision/t.csv', 'CSV', 'x UInt64') SELECT 888"
    )

    node_s3.query("DROP DATABASE IF EXISTS test_fs_db_prefix_collision")
    node_s3.query(
        f"CREATE DATABASE test_fs_db_prefix_collision ENGINE = Filesystem('{long_rel_dir}')"
    )
    assert (
        node_s3.query(
            "SELECT * FROM test_fs_db_prefix_collision.`t.csv` SETTINGS use_hive_partitioning = 0"
        ).strip()
        == "777"
    )

    # `SHOW CREATE DATABASE` serializes the disk-relative form of the qualified path,
    # which the constructor maps back to the same directory (round-trip safe for RESTORE).
    # TSV output escapes the quotes of the string literal, so unescape before matching.
    show_create = node_s3.query("SHOW CREATE DATABASE test_fs_db_prefix_collision").replace(
        "\\'", "'"
    )
    assert f"Filesystem('{long_rel_dir}')" in show_create, show_create

    # Reloading from metadata (which preserves the original user input) must resolve to
    # the same directory instead of stripping or doubling the prefix.
    node_s3.query("DETACH DATABASE test_fs_db_prefix_collision")
    node_s3.query("ATTACH DATABASE test_fs_db_prefix_collision")
    assert (
        node_s3.query(
            "SELECT * FROM test_fs_db_prefix_collision.`t.csv` SETTINGS use_hive_partitioning = 0"
        ).strip()
        == "777"
    )
    node_s3.query("DROP DATABASE test_fs_db_prefix_collision")


def test_local_disk_glob_recursion_depth_guarded():
    """A deeply nested directory tree under a `user_files_policy` disk must surface
    `TOO_DEEP_RECURSION` from the disk-backed `**` glob walker instead of exhausting the
    stack. The disk walker must enforce the same `MAX_LIST_FILES_RECURSION_DEPTH` bound
    as the local-filesystem walker `listFilesWithRegexpMatchingImpl`."""
    # Build a directory chain deeper than MAX_LIST_FILES_RECURSION_DEPTH (1000). The
    # physical (single-slash) path stays well under PATH_MAX; the walker throws at depth
    # 1001 before the path it constructs internally can grow that large.
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            'd=/test_user_files_disk1/deep_glob; '
            'for i in $(seq 1 1100); do d="$d/d"; done; '
            'mkdir -p "$d"',
        ]
    )
    err = node_local.query_and_get_error(
        "SELECT count() FROM file('deep_glob/**', 'CSV', 'x UInt64')"
    )
    assert "TOO_DEEP_RECURSION" in err, err


def test_local_disk_glob_symlink_cycle_pruned():
    """An in-root directory symlink cycle (`dir/loop -> .`) must not make the disk-backed
    `**` glob walker descend until the path length limit and return every file once per
    level; with two such links the walk would branch exponentially."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "mkdir -p /test_user_files_disk1/cycle_glob/sub && "
            "echo 1 > /test_user_files_disk1/cycle_glob/a.csv && "
            "echo 2 > /test_user_files_disk1/cycle_glob/sub/b.csv && "
            "ln -s . /test_user_files_disk1/cycle_glob/loop1 && "
            "ln -s . /test_user_files_disk1/cycle_glob/loop2 && "
            "ln -s .. /test_user_files_disk1/cycle_glob/sub/up",
        ]
    )
    result = node_local.query(
        "SELECT x FROM file('cycle_glob/**', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2", result
    result = node_local.query(
        "SELECT x FROM file('cycle_glob/**/b.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "2", result


def test_s3_truncate_then_insert():
    """`INSERT` after `TRUNCATE TABLE` must work on an S3-backed `File` table.

    `TRUNCATE` leaves a zero-byte object behind (it rewrites an empty file to mirror
    local `::truncate` semantics). A subsequent `INSERT` must rewrite that zero-byte
    object rather than switch to `WriteMode::Append` (a zero-byte object has no format
    prefix to preserve), because `s3_plain` rejects append and the table would otherwise
    become un-insertable after truncation."""
    node_s3.query("DROP TABLE IF EXISTS s3_truncate_insert")
    node_s3.query(
        "CREATE TABLE s3_truncate_insert (x UInt64) ENGINE = File(CSV, 's3_truncate_insert.csv')"
    )
    node_s3.query("INSERT INTO s3_truncate_insert VALUES (1), (2)")
    assert node_s3.query("SELECT count() FROM s3_truncate_insert").strip() == "2"

    node_s3.query("TRUNCATE TABLE s3_truncate_insert")
    assert node_s3.query("SELECT count() FROM s3_truncate_insert").strip() == "0"

    # This INSERT previously failed on `s3_plain`: the zero-byte object left by TRUNCATE
    # made the sink choose `WriteMode::Append`, which `s3_plain` does not support.
    node_s3.query("INSERT INTO s3_truncate_insert VALUES (99)")
    assert node_s3.query("SELECT * FROM s3_truncate_insert").strip() == "99"
    node_s3.query("DROP TABLE s3_truncate_insert")


def test_s3_glob_wildcard_directory_component():
    """A glob with a wildcard *directory* component (e.g. `dir*/data.csv`) must match
    nested objects on an S3-backed `user_files_policy` disk.

    Regression for the disk-glob walker join: after a directory-component glob matches
    (say `wglob_a`), the walker recursed with the parent passed as `wglob_a/` and the
    remaining suffix `/data.csv`, joining them as `wglob_a//data.csv`. POSIX local disks
    collapse the `//`, but object-storage disks treat `wglob_a//data.csv` as a key
    distinct from `wglob_a/data.csv`, so the matching objects were silently missed and
    the query returned no rows."""
    node_s3.query(
        "INSERT INTO FUNCTION file('wglob_a/data.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('wglob_b/data.csv', 'CSV', 'x UInt64') SELECT 2"
    )

    result = node_s3.query(
        "SELECT * FROM file('wglob_*/data.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2", result


def test_s3_recursive_glob_nested_object():
    """A `**` recursive glob must descend into nested directories on an S3-backed disk.

    This covers the recursive branch of the disk-glob walker, which used the same
    parent-directory join that produced a `dir//suffix` double slash. With the bug, the
    file directly under the glob root (`gstar_root/top.csv`) was still found, but the
    object one level deeper (`gstar_root/sub/deep.csv`) was reached only via a recursive
    descent whose prefix became `gstar_root/sub//`, so it was silently missed on object
    storage."""
    node_s3.query(
        "INSERT INTO FUNCTION file('gstar_root/top.csv', 'CSV', 'x UInt64') SELECT 10"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('gstar_root/sub/deep.csv', 'CSV', 'x UInt64') SELECT 20"
    )

    # Both the top-level and the nested object must be matched; the nested one only
    # surfaces if the recursive descent joins paths with a single separator.
    result = node_s3.query(
        "SELECT sum(x) FROM file('gstar_root/**', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "30", result


def test_s3_recursive_glob_middle_literal_suffix():
    """A `**` between literal components (`dir/**/data.csv`) must match the same set of
    objects on an S3-backed `user_files_policy` disk as it does on the local
    `user_files_path` walker: `**/` stands for *zero or more* directory levels.

    Regression for two divergences of `listFilesWithRegexpMatchingOnDisk` from
    `listFilesWithRegexpMatchingImpl`: it lacked the zero-directory branch (so the
    globstar-adjacent file `gmid_root/data.csv` was skipped) and it dropped the `**`
    when descending (so only the *single* level `gmid_root/one/data.csv` matched, while
    deeper `gmid_root/one/two/data.csv` was missed). With the fix all three depths match
    and the non-matching sibling `gmid_root/one/other.csv` is excluded."""
    node_s3.query(
        "INSERT INTO FUNCTION file('gmid_root/data.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('gmid_root/one/data.csv', 'CSV', 'x UInt64') SELECT 2"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('gmid_root/one/two/data.csv', 'CSV', 'x UInt64') SELECT 4"
    )
    # A file whose name does not match the literal suffix must be excluded.
    node_s3.query(
        "INSERT INTO FUNCTION file('gmid_root/one/other.csv', 'CSV', 'x UInt64') SELECT 8"
    )

    result = node_s3.query(
        "SELECT x FROM file('gmid_root/**/data.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2\n4", result


def test_s3_recursive_glob_adjacent_globstars_no_duplicates():
    """Adjacent globstars (`**/**/data.csv`) can reach the same object through both the
    zero-level branch and the recursive descent, so the disk walker must deduplicate its
    matches - otherwise a single object is returned multiple times and its bytes are
    counted more than once in the read progress.

    `gadj_root/data.csv` is reachable with both globstars empty, and
    `gadj_root/one/data.csv` is reachable two ways (`one`+empty and empty+`one`); each
    must appear exactly once."""
    node_s3.query(
        "INSERT INTO FUNCTION file('gadj_root/data.csv', 'CSV', 'x UInt64') SELECT 100"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('gadj_root/one/data.csv', 'CSV', 'x UInt64') SELECT 200"
    )

    # Each matching object must be counted once: two rows, summing to 300 (not 500+,
    # which is what the un-deduplicated walker would return for the twice-reachable file).
    result = node_s3.query(
        "SELECT count(), sum(x) FROM file('gadj_root/**/**/data.csv', 'CSV', 'x UInt64')"
    )
    assert result.strip() == "2\t300", result


def test_local_recursive_glob_middle_literal_suffix():
    """Parity check on a local `user_files_policy` disk: `dir/**/data.csv` must match the
    globstar-adjacent file and every deeper level, exactly like the plain
    `user_files_path` walker. Locks `listFilesWithRegexpMatchingOnDisk` to the semantics
    of `listFilesWithRegexpMatchingImpl` for the disk-backed local case too."""
    node_local.query(
        "INSERT INTO FUNCTION file('lmid_root/data.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_local.query(
        "INSERT INTO FUNCTION file('lmid_root/one/data.csv', 'CSV', 'x UInt64') SELECT 2"
    )
    node_local.query(
        "INSERT INTO FUNCTION file('lmid_root/one/two/data.csv', 'CSV', 'x UInt64') SELECT 4"
    )

    result = node_local.query(
        "SELECT x FROM file('lmid_root/**/data.csv', 'CSV', 'x UInt64') ORDER BY x"
    )
    assert result.strip() == "1\n2\n4", result


def test_user_files_path_inside_policy_disk():
    """With `user_files_policy`, `user_files_path` is a directory inside the disk of the policy.

    `node_sub_path` sets `user_files_path` to `/dev/null/user_files/`. In the local filesystem
    it is unusable (`/dev/null` is a character device), so the server starts only if it does not
    create it as a local directory. On the disk it is `<disk>/dev/null/user_files/`, and `file`
    must resolve all paths there and never reach the rest of the disk."""
    disk_root = "/test_user_files_disk_sub_path"
    user_files = f"{disk_root}/dev/null/user_files"

    node_sub_path.query(
        "INSERT INTO FUNCTION file('sub_path_test.csv', 'CSV', 'x UInt64') SELECT 555"
    )
    assert (
        node_sub_path.query(
            "SELECT * FROM file('sub_path_test.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "555"
    )
    output = node_sub_path.exec_in_container(
        ["bash", "-c", f"cat {user_files}/sub_path_test.csv"]
    )
    assert "555" in output

    # An absolute path inside the user files directory addresses the same file.
    assert (
        node_sub_path.query(
            f"SELECT * FROM file('{user_files}/sub_path_test.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "555"
    )

    # A file at the disk root is outside of the user files directory.
    node_sub_path.exec_in_container(
        ["bash", "-c", f"echo 666 > {disk_root}/outside.csv"]
    )
    for path in [f"{disk_root}/outside.csv", "../../../outside.csv"]:
        error = node_sub_path.query_and_get_error(
            f"SELECT * FROM file('{path}', 'CSV', 'x UInt64')"
        )
        assert "DATABASE_ACCESS_DENIED" in error, error
    assert (
        node_sub_path.query(
            "SELECT groupArray(x) FROM file('*.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "[555]"
    )


def test_encrypted_disk_read_through_idisk_and_reject_local_consumers():
    """A local `DiskEncrypted` `user_files_policy` is not remote, but its backing path holds
    ciphertext. The disk-aware `file` path must read/write the logical (decrypted) contents
    through `IDisk`, while local-only consumers that bypass `IDisk` (here the `filesystem`
    table function) must fail closed instead of exposing the ciphertext / backing files.

    Regression for the fail-open guard that tested only `disk->isRemote()`: a local encrypted
    disk passed that test, so `filesystem()` would list and read the encrypted backing
    directory via `std::filesystem` / `ReadBufferFromFile`."""
    secret = "secret_plaintext_value"

    # `file()` is disk-aware: write and read round-trip to the logical (decrypted) value.
    node_encrypted.query(
        f"INSERT INTO FUNCTION file('enc_test.csv', 'CSV', 'x String') SELECT '{secret}'"
    )
    assert (
        node_encrypted.query(
            "SELECT * FROM file('enc_test.csv', 'CSV', 'x String')"
        ).strip()
        == secret
    )

    # The bytes physically stored on the backing disk must be ciphertext: the plaintext must
    # not appear anywhere under the backing directory. This is exactly why local-POSIX
    # consumers cannot be allowed to read the disk root directly.
    backing = node_encrypted.exec_in_container(
        [
            "bash",
            "-c",
            "grep -rl '" + secret + "' /test_user_files_disk_encrypted_backing/ || true",
        ]
    )
    assert backing.strip() == "", f"plaintext leaked to backing store: {backing}"

    # A local-only consumer must reject the encrypted disk (fail closed), not read ciphertext.
    err = node_encrypted.query_and_get_error("SELECT count() FROM filesystem()")
    assert "not a plain local filesystem disk" in err, err



def test_encrypted_disk_path_virtual_column_and_show_create_database():
    """On a `DiskEncrypted` the disk root is host-absolute but names the backing store, not
    the logical `user_files` namespace. `_path`, the `_path` prefilter and
    `SHOW CREATE DATABASE` must use the disk-relative path, like on `s3_plain`."""
    node_encrypted.query(
        "INSERT INTO FUNCTION file('enc_path/a.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_encrypted.query(
        "INSERT INTO FUNCTION file('enc_path/b.csv', 'CSV', 'x UInt64') SELECT 2"
    )
    assert (
        node_encrypted.query(
            "SELECT _path FROM file('enc_path/a.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "enc_path/a.csv"
    )
    assert (
        node_encrypted.query(
            "SELECT x FROM file('enc_path/*.csv', 'CSV', 'x UInt64') "
            "WHERE _path = 'enc_path/b.csv'"
        ).strip()
        == "2"
    )

    node_encrypted.query("DROP DATABASE IF EXISTS test_fs_db_enc")
    node_encrypted.query("CREATE DATABASE test_fs_db_enc ENGINE = Filesystem('enc_path')")
    assert node_encrypted.query("SELECT * FROM test_fs_db_enc.`a.csv`").strip() == "1"
    show_create = node_encrypted.query("SHOW CREATE DATABASE test_fs_db_enc").replace(
        "\\'", "'"
    )
    assert "Filesystem('enc_path')" in show_create, show_create
    node_encrypted.query("DROP DATABASE test_fs_db_enc")


def test_encrypted_disk_path_prefix_is_not_an_alias():
    """The `encrypted` disk takes a path starting with its own `path` (`encrypted/`) as an already
    wrapped one. A user path with that prefix must still name a distinct logical file inside the
    user files directory, and an insert through it must not land outside that directory."""
    node_encrypted.query(
        "INSERT INTO FUNCTION file('alias_check.csv', 'CSV', 'x UInt64') "
        "SELECT 1 SETTINGS engine_file_truncate_on_insert = 1"
    )
    node_encrypted.query(
        "INSERT INTO FUNCTION file('encrypted/alias_check.csv', 'CSV', 'x UInt64') "
        "SELECT 2 SETTINGS engine_file_truncate_on_insert = 1"
    )
    assert (
        node_encrypted.query(
            "SELECT x FROM file('alias_check.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "1"
    )
    assert (
        node_encrypted.query(
            "SELECT x FROM file('encrypted/alias_check.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "2"
    )
    # Both files are stored inside the user files directory of the backing disk.
    listing = node_encrypted.exec_in_container(
        [
            "bash",
            "-c",
            "cd /test_user_files_disk_encrypted_backing && find . -name alias_check.csv | sort",
        ]
    )
    assert listing.split() == [
        "./encrypted/user_files/alias_check.csv",
        "./encrypted/user_files/encrypted/alias_check.csv",
    ], listing


def test_encrypted_disk_concurrent_appends():
    """Overlapping appends to an existing file on an `encrypted` disk must not corrupt it. Each
    appending writer initializes its encryptor at the plaintext size it sees on opening the file, so
    the writers of one file are serialized until the file is finalized."""
    node_encrypted.query(
        "INSERT INTO FUNCTION file('concurrent_appends.csv', 'CSV', 'x UInt64') "
        "SELECT 1000000 SETTINGS engine_file_truncate_on_insert = 1"
    )

    # Every insert writes slowly, so that the writers overlap without the serialization.
    def insert(i):
        node_encrypted.query(
            "INSERT INTO FUNCTION file('concurrent_appends.csv', 'CSV', 'x UInt64') "
            f"SELECT {i * 100} + number FROM numbers(10) WHERE sleepEachRow(0.05) = 0 "
            "SETTINGS max_block_size = 1"
        )

    threads = [threading.Thread(target=insert, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    expected_sum = 1000000 + sum(i * 100 + n for i in range(4) for n in range(10))
    assert (
        node_encrypted.query(
            "SELECT count(), sum(x) FROM file('concurrent_appends.csv', 'CSV', 'x UInt64')"
        ).strip()
        == f"41\t{expected_sum}"
    )


def test_encrypted_disk_aliased_appends_and_truncate():
    """The writers of one file on an `encrypted` disk are serialized by the identity of the file,
    not by the spelling of its path: overlapping appends through an in-root symlink and its target
    must not corrupt the file. `TRUNCATE` of a `File` table rewrites the file, so it must not
    overlap an append from another storage object either, which would leave ciphertext without
    an encryption header."""
    node_encrypted.query(
        "INSERT INTO FUNCTION file('aliased_appends.csv', 'CSV', 'x UInt64') "
        "SELECT 1000000 SETTINGS engine_file_truncate_on_insert = 1"
    )
    node_encrypted.exec_in_container(
        [
            "bash",
            "-c",
            "ln -sfn aliased_appends.csv "
            "/test_user_files_disk_encrypted_backing/encrypted/user_files/aliased_appends_link.csv",
        ]
    )

    def insert(name, i):
        node_encrypted.query(
            f"INSERT INTO FUNCTION file('{name}', 'CSV', 'x UInt64') "
            f"SELECT {i * 100} + number FROM numbers(10) WHERE sleepEachRow(0.05) = 0 "
            "SETTINGS max_block_size = 1"
        )

    names = ["aliased_appends.csv", "aliased_appends_link.csv"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(insert, names[i % 2], i) for i in range(4)]
        # `result` rethrows the exception of a failed insert.
        for future in futures:
            future.result()

    expected_sum = 1000000 + sum(i * 100 + n for i in range(4) for n in range(10))
    assert (
        node_encrypted.query(
            "SELECT count(), sum(x) FROM file('aliased_appends.csv', 'CSV', 'x UInt64')"
        ).strip()
        == f"41\t{expected_sum}"
    )

    node_encrypted.query("DROP TABLE IF EXISTS aliased_truncate")
    node_encrypted.query(
        "CREATE TABLE aliased_truncate (x UInt64) ENGINE = File(CSV, 'aliased_appends.csv')"
    )
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    insert_future = executor.submit(insert, "aliased_appends_link.csv", 7)
    # Truncate while the append is running.
    for _ in range(200):
        if node_encrypted.query(
            "SELECT count() FROM system.processes WHERE query LIKE 'INSERT INTO FUNCTION file(\\'aliased_appends_link.csv%'"
        ).strip() != "0":
            break
    node_encrypted.query("TRUNCATE TABLE aliased_truncate")
    # Both queries must succeed; otherwise an empty file would pass the check below.
    insert_future.result()
    executor.shutdown()

    # The append either completes before the truncation or starts after it; in both cases the
    # file stays readable and contains whole inserts.
    result = node_encrypted.query("SELECT count(), sum(x) FROM aliased_truncate").strip()
    assert result in ("0\t0", f"10\t{sum(700 + n for n in range(10))}"), result
    node_encrypted.query("DROP TABLE aliased_truncate")


def test_local_literal_partition_id_filename():
    """A literal file name that merely contains the `{_partition_id}` substring, read without
    `INSERT ... PARTITION BY`, must resolve to a real disk-qualified path.

    Regression for the `{_partition_id}` fast path in `getPathsListOnDisk`: it returned the raw
    user input instead of the internal `<disk_path>/<relative>` form, so on the read path
    `splitUserFilesAbsolutePath` could not recover a disk and the file was reported missing
    (`FILE_DOESNT_EXIST`), unlike the local `user_files_path` implementation which pushes the
    resolved absolute path."""
    # The single-quotes keep the literal `{_partition_id}` in the file name (bash does not
    # brace-expand a single-element `{...}`, but quoting makes the intent explicit).
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo 'literal_part' > '/test_user_files_disk1/lit_{_partition_id}.csv'",
        ]
    )

    result = node_local.query(
        "SELECT * FROM file('lit_{_partition_id}.csv', 'CSV', 'x String')"
    )
    assert result.strip() == "literal_part", result


def test_s3_non_glob_directory_trailing_slash():
    """A non-glob directory path with a trailing slash (`file('dir/', ...)`) must read the same
    objects as without the slash (`file('dir', ...)`) on an S3-backed disk.

    Regression for the directory expansion in `getPathsListOnDisk`: `normalizeDiskRelativePath`
    preserved a trailing slash, so `relative_pattern` was `dir/` and the per-entry join produced
    `dir//name`. POSIX local disks collapse the double slash, but `s3_plain` object keys are exact,
    so `file('dir/', ...)` silently missed objects that `file('dir', ...)` finds."""
    node_s3.query(
        "INSERT INTO FUNCTION file('trail_dir/a.csv', 'CSV', 'x UInt64') SELECT 1"
    )
    node_s3.query(
        "INSERT INTO FUNCTION file('trail_dir/b.csv', 'CSV', 'x UInt64') SELECT 2"
    )

    without_slash = node_s3.query(
        "SELECT * FROM file('trail_dir', 'CSV', 'x UInt64') ORDER BY x"
    ).strip()
    with_slash = node_s3.query(
        "SELECT * FROM file('trail_dir/', 'CSV', 'x UInt64') ORDER BY x"
    ).strip()

    assert without_slash == "1\n2", without_slash
    assert with_slash == without_slash, with_slash


def test_encrypted_disk_rejects_embedded_rocksdb():
    """`EmbeddedRocksDB` with an explicit `rocksdb_dir` opens RocksDB via local POSIX APIs
    (`fs::create_directories` / `rocksdb::DB::Open`) under `user_files_path`, so it must reject a
    `user_files_policy` disk that is not plain local. A local `DiskEncrypted` is not remote, so a
    guard testing only `disk->isRemote()` would accept it and operate on the ciphertext backing
    files; the guard must use `isPlainLocalDisk` instead.

    A plain local `user_files_policy` disk (here `node_local`) must still be accepted."""
    node_encrypted.query("DROP TABLE IF EXISTS rocksdb_enc")
    err = node_encrypted.query_and_get_error(
        "CREATE TABLE rocksdb_enc (k UInt64, v String) "
        "ENGINE = EmbeddedRocksDB(0, 'rocksdb_enc_dir') PRIMARY KEY(k)"
    )
    assert "not a plain local filesystem disk" in err, err

    # The plain local policy disk must not be over-rejected: the same statement succeeds there.
    node_local.query("DROP TABLE IF EXISTS rocksdb_plain_local")
    node_local.query(
        "CREATE TABLE rocksdb_plain_local (k UInt64, v String) "
        "ENGINE = EmbeddedRocksDB(0, 'rocksdb_plain_local_dir') PRIMARY KEY(k)"
    )
    node_local.query("INSERT INTO rocksdb_plain_local VALUES (1, 'a')")
    assert node_local.query("SELECT v FROM rocksdb_plain_local WHERE k = 1").strip() == "a"
    node_local.query("DROP TABLE rocksdb_plain_local")


def test_encrypted_disk_filelog_create_rejected_attach_kept():
    """`FileLog` reads and watches files via local POSIX APIs, so a fresh definition (`CREATE`, or
    an `ATTACH` stating the whole definition) must reject a `user_files_policy` disk that is not
    plain local. Replay of a stored definition (a short `ATTACH` and metadata loading at startup)
    must keep the previous contract of the engine's path check instead: log the error and keep
    the table inert, so enabling such a policy never makes an existing `FileLog` table fail to
    load."""
    node_encrypted.query("DROP TABLE IF EXISTS filelog_enc SYNC")
    err = node_encrypted.query_and_get_error(
        "CREATE TABLE filelog_enc (x String) ENGINE = FileLog('filelog_enc_dir', 'CSV')"
    )
    assert "not a plain local filesystem disk" in err, err

    # A full-definition `ATTACH` is user input, so it is validated like `CREATE`.
    err = node_encrypted.query_and_get_error(
        f"ATTACH TABLE filelog_enc UUID '{uuid.uuid4()}' (x String) "
        "ENGINE = FileLog('filelog_enc_dir', 'CSV')"
    )
    assert "not a plain local filesystem disk" in err, err

    # Simulate a table that existed before the policy was enabled: put its stored definition into
    # the database metadata directory and replay it with a short `ATTACH`. An `Ordinary` database
    # is used, because its stored definitions carry no UUID: in an `Atomic` database a short
    # `ATTACH` expects the UUID of the table to be registered already (as for a detached table),
    # and a hand-written definition with an unknown UUID is a logical error.
    # `metadata_path` is relative to the database disk (the server data directory here), while
    # `docker exec` runs in a different working directory, so make the path absolute.
    node_encrypted.query("DROP DATABASE IF EXISTS filelog_enc_db SYNC")
    node_encrypted.query(
        "CREATE DATABASE filelog_enc_db ENGINE = Ordinary",
        settings={"allow_deprecated_database_ordinary": 1},
    )
    try:
        metadata_path = node_encrypted.query(
            "SELECT metadata_path FROM system.databases WHERE name = 'filelog_enc_db'"
        ).strip()
        metadata_dir = os.path.join("/var/lib/clickhouse/", metadata_path).rstrip("/")
        # The directory of an empty `Ordinary` database is created only with its first table.
        node_encrypted.exec_in_container(
            [
                "bash",
                "-c",
                f"mkdir -p {metadata_dir} && "
                "echo \"ATTACH TABLE filelog_enc (x String) ENGINE = FileLog('filelog_enc_dir', 'CSV')\" "
                f"> {metadata_dir}/filelog_enc.sql",
            ]
        )
        node_encrypted.query("ATTACH TABLE filelog_enc_db.filelog_enc")
        assert (
            node_encrypted.query(
                "SELECT engine FROM system.tables WHERE database = 'filelog_enc_db' AND name = 'filelog_enc'"
            ).strip()
            == "FileLog"
        )
        # `contains_in_log` passes the pattern to `bash` in double quotes, so avoid the backticks.
        assert node_encrypted.contains_in_log(
            "the table will not read any data"
        )

        # The inert table can be detached, attached again and dropped.
        node_encrypted.query("DETACH TABLE filelog_enc_db.filelog_enc")
        node_encrypted.query("ATTACH TABLE filelog_enc_db.filelog_enc")
        node_encrypted.query("DROP TABLE filelog_enc_db.filelog_enc SYNC")
    finally:
        node_encrypted.query("DROP DATABASE IF EXISTS filelog_enc_db SYNC")


def test_local_count_from_cache_fast_path():
    """The count-from-cache shortcut (`use_cache_for_count_from_files`) must keep working when a
    plain local disk is configured via `user_files_policy`, exactly as it does with the legacy
    `user_files_path`: the first `count()` reads the file and populates the per-path row-count
    cache, the second is served from the cache and never opens the file.

    Regression for the `user_files_volume` read branch in `StorageFileSource::generate`, which
    used to skip the `stat`-based fast paths entirely, so every policy-backed `count()` re-read
    the file."""
    node_local.query(
        "INSERT INTO FUNCTION file('count_cache_test.csv', 'CSV', 'x UInt64') "
        "SELECT number FROM numbers(1000) "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )

    # The row-count cache treats an entry as stale when the file's mtime is not strictly older
    # than the entry's registration time (second resolution), so a file written in the same
    # second as the first `count()` would defeat the cache. Backdate the mtime to make the
    # cache hit deterministic.
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "touch -d '1 minute ago' /test_user_files_disk1/count_cache_test.csv",
        ]
    )

    # The `log_comment` is unique per invocation so a rerun in the same cluster does not pick
    # up rows an earlier run of this test left in `query_log`.
    run_id = uuid.uuid4().hex
    settings = (
        "SETTINGS use_cache_for_count_from_files = 1, optimize_count_from_files = 1, "
        f"max_threads = 1, log_comment = 'count-cache-{{}}-{run_id}'"
    )
    q1 = node_local.query(
        "SELECT count() FROM file('count_cache_test.csv', 'CSV', 'x UInt64') "
        + settings.format("q1")
    )
    q2 = node_local.query(
        "SELECT count() FROM file('count_cache_test.csv', 'CSV', 'x UInt64') "
        + settings.format("q2")
    )
    assert q1.strip() == "1000", q1
    assert q2 == q1, q2

    node_local.query("SYSTEM FLUSH LOGS query_log")
    # `EngineFileLikeReadFiles` increments only when a real reader over the file is built;
    # a `count()` served from the row-count cache returns before that point.
    reads = node_local.query(
        "SELECT ProfileEvents['EngineFileLikeReadFiles'] FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND log_comment LIKE 'count-cache-q%-{run_id}' "
        "ORDER BY log_comment"
    )
    assert reads.strip() == "1\n0", reads


def test_local_parquet_metadata_cache():
    """The format-level metadata cache (here the Parquet footer cache) must be reachable for files
    on a plain local `user_files_policy` disk: the read path has to compute the same stat-based
    file version token as the legacy `user_files_path` branch and hand it to the input format as
    the object "etag", otherwise every policy-backed read re-parses the footer.

    Regression for the `user_files_volume` read branch in `StorageFileSource::generate` (see
    `test_local_count_from_cache_fast_path`)."""
    node_local.query(
        "INSERT INTO FUNCTION file('metadata_cache_test.parquet', 'Parquet', 'x UInt64') "
        "SELECT number FROM numbers(1000) "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )
    node_local.query("SYSTEM DROP PARQUET METADATA CACHE")

    # The row-count cache would serve the second `count()` before the Parquet reader is built,
    # so disable it to force both queries through the metadata cache. Single-threaded so the
    # hit/miss counts are deterministic. The `log_comment` is unique per invocation so a rerun
    # in the same cluster does not pick up rows an earlier run of this test left in `query_log`.
    run_id = uuid.uuid4().hex
    settings = (
        "SETTINGS use_parquet_metadata_cache = 1, use_cache_for_count_from_files = 0, "
        f"max_threads = 1, log_comment = 'parquet-meta-{{}}-{run_id}'"
    )
    for comment in ["q1", "q2"]:
        result = node_local.query(
            "SELECT count() FROM file('metadata_cache_test.parquet', 'Parquet', 'x UInt64') "
            + settings.format(comment)
        )
        assert result.strip() == "1000", result

    node_local.query("SYSTEM FLUSH LOGS query_log")
    counters = node_local.query(
        "SELECT ProfileEvents['ParquetMetadataCacheHits'], "
        "ProfileEvents['ParquetMetadataCacheMisses'] FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND log_comment LIKE 'parquet-meta-q%-{run_id}' "
        "ORDER BY log_comment"
    )
    assert counters.strip() == "0\t1\n1\t0", counters


@pytest.mark.parametrize("node", [node_local, node_s3], ids=["local", "s3"])
def test_archive_syntax_rejected(node):
    """Archive syntax (`archive.zip :: data.csv`) is not routed through `IDisk`, so it is
    rejected up front for every `user_files_policy` disk — including a plain local one, where
    a silent fall-through would read host-local paths instead of the configured disk.

    The restriction is documented in the `user_files_policy` setting description and on the
    `file` table function / `File` engine docs pages; this test pins the contract."""
    err = node.query_and_get_error(
        "SELECT * FROM file('archive.zip :: data.csv', 'CSV', 'x UInt64')"
    )
    assert "Archive syntax is not supported with user_files_policy" in err, err

    err_engine = node.query_and_get_error(
        "CREATE TABLE archive_engine (x UInt64) ENGINE = File(CSV, 'archive.zip :: data.csv')"
    )
    assert "Archive syntax is not supported with user_files_policy" in err_engine, err_engine


def test_rename_files_after_processing_rejected_on_non_plain_local():
    """`rename_files_after_processing` renames through local filesystem APIs, so on a
    non-plain-local `user_files_policy` disk it would target the metadata path instead of the
    configured backend (and the failure is swallowed in the renamer's destructor). It must be
    rejected up front, while a plain local policy disk keeps working."""
    node_s3.query(
        "INSERT INTO FUNCTION file('rename_reject.csv', 'CSV', 'x UInt64') SELECT 1 "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )
    err = node_s3.query_and_get_error(
        "SELECT * FROM file('rename_reject.csv', 'CSV', 'x UInt64') "
        "SETTINGS rename_files_after_processing = 'processed_%a'"
    )
    assert "`rename_files_after_processing` is not supported" in err, err

    # A plain local policy disk must not be over-rejected: the read succeeds and the file is
    # renamed on the disk.
    node_local.query(
        "INSERT INTO FUNCTION file('rename_ok.csv', 'CSV', 'x UInt64') SELECT 1 "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )
    result = node_local.query(
        "SELECT * FROM file('rename_ok.csv', 'CSV', 'x UInt64') "
        "SETTINGS rename_files_after_processing = 'processed_%a'"
    )
    assert result.strip() == "1", result
    assert (
        node_local.query(
            "SELECT count() FROM file('processed_rename_ok.csv', 'CSV', 'x UInt64')"
        ).strip()
        == "1"
    )


@pytest.mark.parametrize("node", [node_s3, node_encrypted], ids=["s3", "encrypted"])
def test_local_data_lake_rejected_before_touching_the_filesystem(node):
    """A local data lake (`IcebergLocal` / `DeltaLakeLocal` / `PaimonLocal`) reads through
    `LocalObjectStorage`, i.e. the host filesystem namespace, so a non-plain-local
    `user_files_policy` disk must be rejected.

    Regression for the ordering of that rejection: it used to happen in
    `DataLakeConfiguration::assertLocalPathCorrect`, i.e. only *after*
    `StorageLocalConfiguration::createObjectStorage` had already constructed
    `LocalObjectStorage`, whose constructor eagerly calls `fs::create_directories` on the key
    prefix. An unsupported configuration therefore mutated the local filesystem before the
    query failed. The guard must fail closed before the local backend is constructed."""
    err = node.query_and_get_error(
        "CREATE TABLE local_data_lake (x UInt64) ENGINE = IcebergLocal('lake_dir')"
    )
    assert "not a plain local filesystem disk" in err, err

    # Nothing must have been created on the host filesystem for the rejected table.
    listing = node.exec_in_container(
        ["bash", "-c", "find / -xdev -maxdepth 6 -name 'lake_dir' -print || true"]
    )
    assert listing.strip() == "", f"rejected query created local paths: {listing}"

    # A plain local policy disk must not be over-rejected: the disk guard passes and the
    # failure is about the missing Iceberg metadata, not the `user_files_policy` disk.
    err_local = node_local.query_and_get_error(
        "CREATE TABLE local_data_lake (x UInt64) ENGINE = IcebergLocal('lake_dir')"
    )
    assert "not a plain local filesystem disk" not in err_local, err_local


@pytest.mark.parametrize("node", [node_local, node_s3], ids=["local", "s3"])
def test_url_database_file_scheme(node):
    """A `file://` table of a `URL` database delegates to the `file` engine, which reads
    policy-backed files through `IDisk`. The existence preflight in
    `DatabaseURL::checkFileURLExists` must therefore also be disk-aware: probing
    `getUserFilesPath` with `std::filesystem` would reject valid objects on a disk-backed
    `user_files_policy` (for `s3_plain` the "path" is an object-key prefix that does not
    exist on the host filesystem) with `FILE_DOESNT_EXIST` before the delegate is built."""
    node.query(
        "INSERT INTO FUNCTION file('urldb.csv', 'CSV', 'x UInt64') SELECT 42 "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )
    node.query("DROP DATABASE IF EXISTS test_url_db")
    node.query("CREATE DATABASE test_url_db ENGINE = URL('file://')")

    assert node.query("SELECT * FROM test_url_db.`urldb.csv`").strip() == "42"
    assert node.query("EXISTS TABLE test_url_db.`urldb.csv`").strip() == "1"

    # A missing file must still be reported by the disk-aware preflight: `tryGetTable`
    # returns no table, and the analyzer reports the identifier as an unknown table
    # (same as with a plain local `user_files_path`).
    err = node.query_and_get_error("SELECT * FROM test_url_db.`no_such_file.csv`")
    assert "UNKNOWN_TABLE" in err, err
    assert node.query("EXISTS TABLE test_url_db.`no_such_file.csv`").strip() == "0"

    node.query("DROP DATABASE test_url_db")


@pytest.mark.parametrize("node", [node_local, node_s3], ids=["local", "s3"])
def test_url_database_file_scheme_does_not_probe_without_file_grant(node):
    """A user without the `FILE` source grant must not learn whether a policy-backed
    `file://` target exists through `EXISTS TABLE` or a different error from `SELECT`."""
    user = "user_files_policy_no_file_grant"
    database = "test_url_access_db"
    filename = "url_access.csv"

    node.query(f"DROP USER IF EXISTS {user}")
    node.query(f"DROP DATABASE IF EXISTS {database}")
    node.query(
        f"INSERT INTO FUNCTION file('{filename}', 'CSV', 'x UInt64') SELECT 42 "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )
    node.query(f"CREATE DATABASE {database} ENGINE = URL('file://')")
    node.query(f"CREATE USER {user}")
    node.query(f"GRANT SHOW TABLES ON {database}.* TO {user}")

    try:
        assert node.query(f"EXISTS TABLE {database}.`{filename}`", user=user).strip() == "1"
        assert node.query(f"EXISTS TABLE {database}.`missing.csv`", user=user).strip() == "1"

        existing_error = node.query_and_get_error(
            f"SELECT * FROM {database}.`{filename}`", user=user
        )
        missing_error = node.query_and_get_error(
            f"SELECT * FROM {database}.`missing.csv`", user=user
        )
        assert "ACCESS_DENIED" in existing_error, existing_error
        assert "ACCESS_DENIED" in missing_error, missing_error
    finally:
        node.query(f"DROP USER IF EXISTS {user}")
        node.query(f"DROP DATABASE IF EXISTS {database}")


@pytest.mark.parametrize(
    "node, lazy_expected",
    [(node_local, True), (node_s3, False), (node_encrypted, False)],
    ids=["local", "s3", "encrypted"],
)
def test_parquet_lazy_materialization_only_on_plain_local_disk(node, lazy_expected):
    """The lazy `Parquet` materialization pass (`query_plan_optimize_lazy_materialization_for_file`)
    reopens the recorded paths directly with `stat` + `ReadBufferFromFile`, bypassing `IDisk`.
    On a policy backed by a non-plain-local disk those paths are object keys (`s3_plain`) or
    ciphertext backing paths (`DiskEncrypted`), so the optimization must stay off there: the
    query must keep the single-pass plan and return correct rows instead of throwing
    `CANNOT_STAT` or rereading the wrong bytes. On a plain local disk the recorded paths are
    the very files the main pass read, so the optimization must stay available."""
    node.query(
        "INSERT INTO FUNCTION file('lazy_mat.parquet', Parquet, 'k UInt64, s String') "
        "SELECT number, concat('value_', toString(number)) FROM numbers(100) "
        "SETTINGS engine_file_truncate_on_insert = 1"
    )

    query = (
        "SELECT k, s FROM file('lazy_mat.parquet', Parquet, 'k UInt64, s String') "
        "ORDER BY k DESC LIMIT 3"
    )
    settings = {"query_plan_optimize_lazy_materialization_for_file": 1}

    result = node.query(query, settings=settings)
    assert result.split("\n")[:3] == ["99\tvalue_99", "98\tvalue_98", "97\tvalue_97"]

    explain = node.query("EXPLAIN " + query, settings=settings)
    assert ("LazilyReadFromFile" in explain) == lazy_expected


@pytest.mark.parametrize(
    "node", [node_local, node_s3, node_encrypted], ids=["local", "s3", "encrypted"]
)
@pytest.mark.parametrize("snappy_mode", ["basic", "framed"])
def test_snappy_mode_round_trip_through_disk(node, snappy_mode):
    """`snappy` has two incompatible wire formats and `snappy_mode` selects between them. The
    disk-backed read helper used to ignore the setting and always decode `SnappyMode::Basic`,
    so a file written with `snappy_mode = 'framed'` could be written but never read back under
    `user_files_policy`. Both modes must round-trip on every disk type."""
    filename = f"snappy_{snappy_mode}_{uuid.uuid4().hex}.csv.snappy"
    node.query(
        f"INSERT INTO FUNCTION file('{filename}', 'CSV', 'x UInt64') "
        "SELECT number FROM numbers(10) "
        f"SETTINGS engine_file_truncate_on_insert = 1, snappy_mode = '{snappy_mode}'"
    )
    result = node.query(
        f"SELECT sum(x) FROM file('{filename}', 'CSV', 'x UInt64') "
        f"SETTINGS snappy_mode = '{snappy_mode}'"
    )
    assert result.strip() == "45", result


@pytest.mark.parametrize("node", [node_s3, node_encrypted], ids=["s3", "encrypted"])
def test_distributed_format_rejected_on_non_plain_local(node):
    """The `Distributed` format is read by `DistributedAsyncInsertSource`, which opens a
    `ReadBufferFromFile` on the path it is handed instead of going through `IDisk`. On
    `s3_plain` that path is an object key naming no local file, and on `DiskEncrypted` it is
    the ciphertext backing path, so the combination must be refused rather than silently
    reading unrelated - or encrypted - local bytes."""
    err = node.query_and_get_error(
        "SELECT * FROM file('distributed_reject.bin', 'Distributed')"
    )
    assert "Distributed format is not supported" in err, err

    err = node.query_and_get_error(
        "CREATE TABLE distributed_reject (x UInt64) "
        "ENGINE = File(Distributed, 'distributed_reject.bin')"
    )
    assert "Distributed format is not supported" in err, err


def test_distributed_format_allowed_on_plain_local_disk():
    """A plain local policy disk must not be over-rejected: the path denotes the very local
    file the disk would return, so `Distributed` stays available and fails only because there
    is no such file."""
    err = node_local.query_and_get_error(
        "SELECT * FROM file('distributed_missing.bin', 'Distributed')"
    )
    assert "Distributed format is not supported" not in err, err


def test_local_write_through_dangling_symlink_rejected():
    """A dangling in-root symlink is resolved by the containment check: writing through
    `<disk_root>/out.csv -> /outside/new.csv` would otherwise create the outside target."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /tmp/dangling_target && mkdir -p /tmp/dangling_target && "
            "ln -snf /tmp/dangling_target/new.csv /test_user_files_disk1/dangling.csv",
        ]
    )
    try:
        err = node_local.query_and_get_error(
            "INSERT INTO FUNCTION file('dangling.csv', 'CSV', 'x UInt64') SELECT 1"
        )
        assert "DATABASE_ACCESS_DENIED" in err, err
        assert (
            node_local.exec_in_container(
                ["bash", "-c", "test -e /tmp/dangling_target/new.csv && echo exists || echo absent"]
            ).strip()
            == "absent"
        )
    finally:
        node_local.exec_in_container(
            ["bash", "-c", "rm -rf /test_user_files_disk1/dangling.csv /tmp/dangling_target"]
        )


def test_local_rename_after_processing_destination_through_symlink_rejected():
    """The destination of `rename_files_after_processing` must stay inside the disk root once
    symlinks are resolved: the rule may contain slashes and name an in-root symlink."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /tmp/rename_target && mkdir -p /tmp/rename_target && "
            "ln -snf /tmp/rename_target /test_user_files_disk1/rename_escape && "
            "echo 1 > /test_user_files_disk1/rename_src.csv",
        ]
    )
    try:
        node_local.query(
            "SELECT * FROM file('rename_src.csv', 'CSV', 'x UInt64') "
            "SETTINGS rename_files_after_processing = 'rename_escape/%a'"
        )
        assert (
            node_local.exec_in_container(
                [
                    "bash",
                    "-c",
                    "ls /tmp/rename_target; test -e /test_user_files_disk1/rename_src.csv && echo kept",
                ]
            ).strip()
            == "kept"
        )
    finally:
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /test_user_files_disk1/rename_escape /test_user_files_disk1/rename_src.csv /tmp/rename_target",
            ]
        )


def test_local_filelog_skips_child_symlink_outside_disk():
    """`FileLog` checks every file it finds in the directory, not only the configured path.
    The check comes before probing the file, so a child pointing to a missing outside target or into an
    outside symlink loop is skipped like any other outside file instead of failing `CREATE TABLE`."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /test_user_files_disk1/filelog_dir /tmp/filelog_missing_probe /tmp/filelog_loop_probe && "
            "mkdir -p /test_user_files_disk1/filelog_dir && "
            "echo inside > /test_user_files_disk1/filelog_dir/ok.log && "
            "echo secret > /tmp/filelog_secret.log && "
            "ln -snf /tmp/filelog_secret.log /test_user_files_disk1/filelog_dir/leak.log && "
            "ln -snf /tmp/filelog_missing_probe/file.log /test_user_files_disk1/filelog_dir/missing.log && "
            "ln -snf filelog_loop_probe /tmp/filelog_loop_probe && "
            "ln -snf /tmp/filelog_loop_probe/file.log /test_user_files_disk1/filelog_dir/loop.log",
        ]
    )
    try:
        node_local.query(
            "CREATE TABLE filelog_child_symlink (line String) ENGINE = FileLog('filelog_dir', 'LineAsString')"
        )
        result = node_local.query(
            "SELECT line FROM filelog_child_symlink ORDER BY line "
            "SETTINGS stream_like_engine_allow_direct_select = 1"
        )
        assert result.strip() == "inside", result
    finally:
        node_local.query("DROP TABLE IF EXISTS filelog_child_symlink SYNC")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /test_user_files_disk1/filelog_dir /tmp/filelog_secret.log /tmp/filelog_loop_probe",
            ]
        )


def test_local_filelog_checks_normalized_path():
    """`..` after a symlink must not let the containment check see a different file than `FileLog` probes:
    `a/../b/file.log` resolves inside the disk through `a`, but is read as `b/file.log`, outside of it."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /test_user_files_disk1/filelog_norm /tmp/filelog_norm_outside && "
            "mkdir -p /test_user_files_disk1/filelog_norm/deep/sub /tmp/filelog_norm_outside && "
            "echo secret > /tmp/filelog_norm_outside/present.log && "
            "ln -snf /test_user_files_disk1/filelog_norm/deep/sub /test_user_files_disk1/filelog_norm/a && "
            "ln -snf /tmp/filelog_norm_outside /test_user_files_disk1/filelog_norm/b",
        ]
    )
    try:
        # An existing and a missing outside target fail in the same way, without probing the target.
        for name in ["present.log", "missing.log"]:
            err = node_local.query_and_get_error(
                "CREATE TABLE filelog_norm (line String) "
                f"ENGINE = FileLog('filelog_norm/a/../b/{name}', 'LineAsString')"
            )
            assert "should be inside" in err, err
    finally:
        node_local.query("DROP TABLE IF EXISTS filelog_norm SYNC")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /test_user_files_disk1/filelog_norm /tmp/filelog_norm_outside",
            ]
        )


def test_local_filelog_rechecks_retargeted_symlink_before_opening():
    """A tracked file is opened only at the first read, so its symlink may have been retargeted
    outside the disk root after `CREATE TABLE` checked it: the path is checked again on opening."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "echo safe > /test_user_files_disk1/filelog_safe.log && "
            "ln -snf /test_user_files_disk1/filelog_safe.log /test_user_files_disk1/filelog_live.log && "
            "echo secret > /tmp/filelog_retarget_secret.log",
        ]
    )
    try:
        node_local.query(
            "CREATE TABLE filelog_retarget (line String) ENGINE = FileLog('filelog_live.log', 'LineAsString')"
        )
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "ln -snf /tmp/filelog_retarget_secret.log /test_user_files_disk1/filelog_live.log",
            ]
        )
        result = node_local.query(
            "SELECT line FROM filelog_retarget SETTINGS stream_like_engine_allow_direct_select = 1"
        )
        assert "secret" not in result, result
        # `SYSTEM RESET FILELOG` probes the size of the file: it must not reveal the size of the outside target.
        for reset in ["OFFSET 18446744073709551615", "TO END"]:
            err = node_local.query_and_get_error(
                f"SYSTEM RESET FILELOG filelog_retarget FILE 'filelog_live.log' {reset}"
            )
            assert "DATABASE_ACCESS_DENIED" in err, err
            assert "bytes" not in err, err
    finally:
        node_local.query("DROP TABLE IF EXISTS filelog_retarget SYNC")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -f /test_user_files_disk1/filelog_live.log /test_user_files_disk1/filelog_safe.log "
                "/tmp/filelog_retarget_secret.log",
            ]
        )


def test_local_numbered_destination_through_dangling_symlink_rejected():
    """With `engine_file_allow_create_multiple_files` an insert into a populated file writes to a
    numbered sibling, which must pass the containment check like the original destination."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /tmp/numbered_target /test_user_files_disk1/numbered.parquet && "
            "mkdir -p /tmp/numbered_target && "
            "ln -snf /tmp/numbered_target/new.parquet /test_user_files_disk1/numbered.1.parquet",
        ]
    )
    try:
        node_local.query(
            "INSERT INTO FUNCTION file('numbered.parquet', 'Parquet', 'x UInt64') SELECT 1"
        )
        err = node_local.query_and_get_error(
            "INSERT INTO FUNCTION file('numbered.parquet', 'Parquet', 'x UInt64') SELECT 2 "
            "SETTINGS engine_file_allow_create_multiple_files = 1"
        )
        assert "DATABASE_ACCESS_DENIED" in err, err
        assert (
            node_local.exec_in_container(
                ["bash", "-c", "test -e /tmp/numbered_target/new.parquet && echo exists || echo absent"]
            ).strip()
            == "absent"
        )
    finally:
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /test_user_files_disk1/numbered.parquet /test_user_files_disk1/numbered.1.parquet "
                "/tmp/numbered_target",
            ]
        )


def test_local_filesystem_database_write_needs_write_grant():
    """With `enable_read_write_grants` a `READ ON FILE` grant does not allow writing, so the tables
    of a `Filesystem` database check `WRITE ON FILE` for a write even after reading is allowed."""
    user = "fsdb_writer"
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /test_user_files_disk1/fsdb_write && mkdir -p /test_user_files_disk1/fsdb_write && "
            "echo 1 > /test_user_files_disk1/fsdb_write/data.csv",
        ]
    )
    node_local.query("DROP DATABASE IF EXISTS fsdb_write")
    node_local.query(f"DROP USER IF EXISTS {user}")
    try:
        node_local.query("CREATE DATABASE fsdb_write ENGINE = Filesystem('fsdb_write')")
        node_local.query(f"CREATE USER {user}")
        node_local.query(f"GRANT SELECT, INSERT, TRUNCATE ON fsdb_write.* TO {user}")
        node_local.query(f"GRANT CREATE TEMPORARY TABLE ON *.* TO {user}")
        node_local.query(f"GRANT READ ON FILE TO {user}")

        assert node_local.query("SELECT * FROM fsdb_write.`data.csv`", user=user).strip() == "1"

        for query, settings in [
            ("INSERT INTO fsdb_write.`data.csv` VALUES (2)", {}),
            ("INSERT INTO fsdb_write.`data.csv` VALUES (2)", {"async_insert": 1, "wait_for_async_insert": 0}),
            ("TRUNCATE TABLE fsdb_write.`data.csv`", {}),
        ]:
            err = node_local.query_and_get_error(query, user=user, settings=settings)
            assert "ACCESS_DENIED" in err, err
        assert node_local.query("SELECT * FROM fsdb_write.`data.csv`").strip() == "1"

        node_local.query(f"GRANT WRITE ON FILE TO {user}")
        node_local.query("INSERT INTO fsdb_write.`data.csv` VALUES (2)", user=user)
        assert node_local.query("SELECT * FROM fsdb_write.`data.csv` ORDER BY ALL", user=user).strip() == "1\n2"
        node_local.query("TRUNCATE TABLE fsdb_write.`data.csv`", user=user)
        assert node_local.query("SELECT count() FROM fsdb_write.`data.csv`", user=user).strip() == "0"
    finally:
        node_local.query("DROP DATABASE IF EXISTS fsdb_write")
        node_local.query(f"DROP USER IF EXISTS {user}")
        node_local.exec_in_container(["bash", "-c", "rm -rf /test_user_files_disk1/fsdb_write"])



def test_local_filesystem_database_materialized_view_needs_write_grant():
    """A materialized view writes into its target through a write session, not through `write`, so
    a `Filesystem` database table as the target must check `WRITE ON FILE` of the definer there."""
    definer = "fsdb_mv_definer"
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /test_user_files_disk1/fsdb_mv && mkdir -p /test_user_files_disk1/fsdb_mv && "
            "echo 1 > /test_user_files_disk1/fsdb_mv/data.csv",
        ]
    )
    node_local.query("DROP TABLE IF EXISTS fsdb_mv_view")
    node_local.query("DROP TABLE IF EXISTS fsdb_mv_source")
    node_local.query("DROP DATABASE IF EXISTS fsdb_mv")
    node_local.query(f"DROP USER IF EXISTS {definer}")
    try:
        node_local.query("CREATE DATABASE fsdb_mv ENGINE = Filesystem('fsdb_mv')")
        node_local.query("CREATE TABLE fsdb_mv_source (c1 Nullable(Int64)) ENGINE = Null")
        node_local.query(f"CREATE USER {definer}")
        node_local.query(f"GRANT SELECT ON default.fsdb_mv_source TO {definer}")
        node_local.query(f"GRANT SELECT, INSERT ON fsdb_mv.* TO {definer}")
        node_local.query(f"GRANT READ ON FILE TO {definer}")
        node_local.query(
            f"CREATE MATERIALIZED VIEW fsdb_mv_view TO fsdb_mv.`data.csv` "
            f"DEFINER = {definer} SQL SECURITY DEFINER AS SELECT c1 FROM fsdb_mv_source"
        )

        err = node_local.query_and_get_error("INSERT INTO fsdb_mv_source VALUES (2)")
        assert "ACCESS_DENIED" in err, err
        assert node_local.query("SELECT * FROM fsdb_mv.`data.csv`").strip() == "1"

        node_local.query(f"GRANT WRITE ON FILE TO {definer}")
        node_local.query("INSERT INTO fsdb_mv_source VALUES (2)")
        assert node_local.query("SELECT * FROM fsdb_mv.`data.csv` ORDER BY ALL").strip() == "1\n2"
    finally:
        node_local.query("DROP TABLE IF EXISTS fsdb_mv_view")
        node_local.query("DROP TABLE IF EXISTS fsdb_mv_source")
        node_local.query("DROP DATABASE IF EXISTS fsdb_mv")
        node_local.query(f"DROP USER IF EXISTS {definer}")
        node_local.exec_in_container(["bash", "-c", "rm -rf /test_user_files_disk1/fsdb_mv"])


def test_local_file_dictionary_reload_rechecks_path():
    """A DDL-created `FILE` dictionary is checked against the policy at every load, not only on
    creation: a reload opens the path again, and an in-root symlink could have been retargeted
    outside the disk root since then."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "mkdir -p /tmp/dict_reload_outside && printf '1\\tsecret\\n' > /tmp/dict_reload_outside/secret.tsv && "
            "printf '1\\tsafe\\n' > /test_user_files_disk1/dict_reload_safe.tsv && "
            "ln -snf /test_user_files_disk1/dict_reload_safe.tsv /test_user_files_disk1/dict_reload_live.tsv",
        ]
    )
    node_local.query("DROP DICTIONARY IF EXISTS dict_reload")
    try:
        node_local.query(
            "CREATE DICTIONARY dict_reload (id UInt64, value String) PRIMARY KEY id "
            "SOURCE(FILE(PATH '/test_user_files_disk1/dict_reload_live.tsv' FORMAT 'TabSeparated')) "
            "LAYOUT(FLAT()) LIFETIME(0)"
        )
        assert node_local.query("SELECT dictGet('dict_reload', 'value', toUInt64(1))").strip() == "safe"

        node_local.exec_in_container(
            ["bash", "-c", "ln -snf /tmp/dict_reload_outside/secret.tsv /test_user_files_disk1/dict_reload_live.tsv"]
        )
        err = node_local.query_and_get_error("SYSTEM RELOAD DICTIONARY dict_reload")
        assert "PATH_ACCESS_DENIED" in err, err
        assert node_local.query("SELECT dictGet('dict_reload', 'value', toUInt64(1))").strip() == "safe"
    finally:
        node_local.query("DROP DICTIONARY IF EXISTS dict_reload")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /tmp/dict_reload_outside /test_user_files_disk1/dict_reload_safe.tsv /test_user_files_disk1/dict_reload_live.tsv",
            ]
        )


def test_s3_brace_alternative_outside_prefix_rejected():
    """Every path the `{a,b,c}` groups expand to is validated before a disk operation: an absolute
    or escaping alternative would otherwise be joined with the key prefix of `s3_plain` into a key
    outside of it."""
    node_s3.query("INSERT INTO FUNCTION file('brace_inside.csv', 'CSV', 'x UInt64') SELECT 1")
    assert (
        node_s3.query("SELECT * FROM file('{brace_inside,missing}.csv', 'CSV', 'x UInt64')").strip()
        == "1"
    )
    for pattern in ["{/private/secret.csv,missing}", "{../secret,missing}.csv"]:
        err = node_s3.query_and_get_error(f"SELECT * FROM file('{pattern}', 'CSV', 'x String')")
        assert "DATABASE_ACCESS_DENIED" in err, err


def test_local_embedded_rocksdb_pins_resolved_directory():
    """An explicit `EmbeddedRocksDB` path is checked at `CREATE TABLE`, but a symlink on the way
    may be retargeted outside the disk root afterwards. The table keeps using the directory
    resolved at creation, so neither an `INSERT` (a bulk insert writes temporary SST files into
    the database directory) nor `TRUNCATE TABLE` (a recursive deletion) touches the files
    outside."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /test_user_files_disk1/rocksdb_safe /test_user_files_disk1/rocksdb_live /tmp/rocksdb_outside && "
            "mkdir -p /test_user_files_disk1/rocksdb_safe /tmp/rocksdb_outside/db && "
            "chown -R clickhouse:clickhouse /tmp/rocksdb_outside 2>/dev/null; "
            "echo keep > /tmp/rocksdb_outside/db/keep.txt && "
            "ln -snf /test_user_files_disk1/rocksdb_safe /test_user_files_disk1/rocksdb_live",
        ]
    )
    try:
        node_local.query(
            "CREATE TABLE rocksdb_retarget (k UInt64, v String) "
            "ENGINE = EmbeddedRocksDB(0, 'rocksdb_live/db') PRIMARY KEY(k)"
        )
        node_local.query("INSERT INTO rocksdb_retarget VALUES (1, 'a')")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "ln -snf /tmp/rocksdb_outside /test_user_files_disk1/rocksdb_live",
            ]
        )
        node_local.query("INSERT INTO rocksdb_retarget VALUES (2, 'b')")
        assert node_local.query("SELECT count() FROM rocksdb_retarget").strip() == "2"
        node_local.query("TRUNCATE TABLE rocksdb_retarget")
        node_local.query("INSERT INTO rocksdb_retarget VALUES (3, 'c')")
        assert node_local.query("SELECT k FROM rocksdb_retarget").strip() == "3"
        assert (
            node_local.exec_in_container(
                ["bash", "-c", "ls -A /tmp/rocksdb_outside/db"]
            ).strip()
            == "keep.txt"
        )

        # A directory outside of the disk root is rejected the same way whether it is missing
        # or is a symlink loop, so the error does not disclose the filesystem state outside.
        node_local.exec_in_container(
            ["bash", "-c", "ln -snf probe /tmp/rocksdb_outside/probe"]
        )
        for outside_dir in ["/tmp/rocksdb_outside/missing/db", "/tmp/rocksdb_outside/probe/db"]:
            err = node_local.query_and_get_error(
                "CREATE TABLE rocksdb_outside (k UInt64) "
                f"ENGINE = EmbeddedRocksDB(0, '{outside_dir}') PRIMARY KEY(k)"
            )
            assert "Path must be inside user-files path" in err, err
            assert "symbolic links" not in err, err
    finally:
        node_local.query("DROP TABLE IF EXISTS rocksdb_retarget SYNC")
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /test_user_files_disk1/rocksdb_safe /test_user_files_disk1/rocksdb_live /tmp/rocksdb_outside",
            ]
        )


def test_local_errors_logger_checks_every_candidate_name():
    """`input_format_record_errors_file_path` appends `_new` while the name exists. Every candidate
    is checked before probing its existence, so whether an outside symlink target exists is not
    revealed: the query fails the same way for a present and a missing target."""
    node_local.exec_in_container(
        [
            "bash",
            "-c",
            "rm -rf /tmp/errors_logger_target && mkdir -p /tmp/errors_logger_target && "
            "touch /test_user_files_disk1/errors_logger && "
            "ln -snf /tmp/errors_logger_target/victim /test_user_files_disk1/errors_logger_new",
        ]
    )
    query = (
        "SELECT * FROM format('CSV', 'x UInt8', '1') "
        "SETTINGS input_format_record_errors_file_path = 'errors_logger'"
    )
    try:
        for create_target in [False, True]:
            if create_target:
                node_local.exec_in_container(
                    ["bash", "-c", "touch /tmp/errors_logger_target/victim"]
                )
            err = node_local.query_and_get_error(query)
            assert "DATABASE_ACCESS_DENIED" in err, err
            assert "errors_logger_new`" in err, err
    finally:
        node_local.exec_in_container(
            [
                "bash",
                "-c",
                "rm -rf /tmp/errors_logger_target /test_user_files_disk1/errors_logger "
                "/test_user_files_disk1/errors_logger_new",
            ]
        )
