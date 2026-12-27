#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir=$(mktemp -d "$CLICKHOUSE_TMP/zip_listing.XXXXXX")
trap 'rm -rf "$dir"' EXIT

python3 - "$dir" <<'PY'
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1] + "/data1.zip", "w") as archive:
    archive.writestr("a.csv", b"1\n" * 1048576)
    archive.writestr("b.csv", b"2\n")
    archive.writestr("other.txt", b"3\n")
    archive.writestr("dir/k=7/nested.csv", b"4\n")

with zipfile.ZipFile(sys.argv[1] + "/data2.zip", "w") as archive:
    archive.writestr("c.csv", b"3\n" * 262144)

with zipfile.ZipFile(sys.argv[1] + "/comment.zip", "w") as archive:
    archive.writestr("d.csv", b"5\n")
    archive.comment = b"x" * 65535
PY

prefix="${CLICKHOUSE_TEST_UNIQUE_NAME}/p=42"
for name in data1.zip data2.zip comment.zip; do
    $CLICKHOUSE_CLIENT --use_hive_partitioning 0 --query "INSERT INTO FUNCTION s3(s3_conn, filename = '$prefix/$name', format = RawBLOB)
        SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$dir/$name"
done

# One listing and a small range per ZIP suffice, even when a whole archive fits in the prefetch buffer.
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$(random_str 10)"
$CLICKHOUSE_CLIENT --query_id "$query_id" --query "
    SELECT p, replaceOne(_path, 'test/$prefix/', ''), _size
    FROM s3(s3_conn, filename = '$prefix/data*.zip :: *.csv', format = One)
    ORDER BY _path
    SETTINGS log_queries = 1, use_hive_partitioning = 1, enable_parallel_replicas = 0, s3_list_object_parallelism = 1,
        remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0,
        max_read_buffer_size_remote_fs = 1048576, max_download_buffer_size = 10485760,
        enable_filesystem_cache = 0, use_page_cache_for_object_storage = 0, table_engine_read_through_distributed_cache = 0,
        use_cache_for_count_from_files = 0"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT ProfileEvents['S3ListObjects'], ProfileEvents['S3HeadObject'], ProfileEvents['S3GetObject'],
        ProfileEvents['ReadBufferFromS3Bytes'] BETWEEN 1 AND 65536, ProfileEvents['ObjectStorageReadObjects']
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '$query_id' AND type = 'QueryFinish'
    SETTINGS enable_parallel_replicas = 0"

# A recursive member pattern still needs a real path to infer the partition inside the ZIP.
$CLICKHOUSE_CLIENT --query "SELECT p, k, _file FROM s3(s3_conn, filename = '$prefix/data*.zip :: **nested.csv', format = One)
    SETTINGS use_hive_partitioning = 1, enable_parallel_replicas = 0"

# A long comment puts the end record outside the initial read.
$CLICKHOUSE_CLIENT --query "SELECT _file, x FROM s3(s3_conn, filename = '$prefix/comment.zip :: *.csv', format = CSV, structure = 'x UInt8')"
