#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas
# Random settings limits: input_format_parquet_preserve_order=(0, 0)
# Tag no-fasttest: needs Parquet and S3
# Tag no-parallel: asserts `QueryConditionCacheHits` on the instance-wide query condition cache, which a parallel
# test can clear at any moment (see 04498_query_condition_cache_local_files.sh).
# Tag no-parallel-replicas: asserts on `ProfileEvents` of the initial query, but with parallel replicas the replicas use the query condition cache

# Every row group below has a row matching `k % 100000 < 100` (each one spans at least 100000 rows, and the last row
# matches), so no row group can be skipped; a repeated query must still skip the 8192-row blocks without a match.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${USER_FILES_PATH:?}/${CLICKHOUSE_DATABASE}/05331_query_condition_cache.parquet"
STRINGS_FILE="${USER_FILES_PATH:?}/${CLICKHOUSE_DATABASE}/05331_query_condition_cache_strings.parquet"
SETTINGS="use_query_condition_cache = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1"

function run()
{
    local table=$1 condition=$2 tag=$3 extra_settings=${4:-}
    for i in 1 2; do
        ${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}_$i" --query "
            SELECT count(), sum(v) FROM $table WHERE $condition SETTINGS $SETTINGS${extra_settings:+, $extra_settings}"
    done
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(v) FROM $table WHERE $condition SETTINGS use_query_condition_cache = 0"
}

# Rows [100000 * i, 100000 * i + 100) lie each in one 8192-row block and row 1000000 in the last 577-row one: 10 * 8192 + 577 = 82497.
function check_second_run()
{
    local tag=$1
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT
            maxIf(ProfileEvents['QueryConditionCacheMisses'], endsWith(query_id, '_1')),
            maxIf(ProfileEvents['QueryConditionCacheHits'], endsWith(query_id, '_1')),
            maxIf(ProfileEvents['QueryConditionCacheMisses'], endsWith(query_id, '_2')),
            maxIf(ProfileEvents['QueryConditionCacheHits'], endsWith(query_id, '_2')),
            maxIf(ProfileEvents['ParquetRowsFilterExpression'], endsWith(query_id, '_2'))
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish'
            AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}_')"
}

# A TopN read skips the rows beyond its threshold, so its row blocks must not be stored: a plain read
# after it would skip matching rows. The last line checks that the threshold did skip row groups.
function run_top_k()
{
    local table=$1 tag=$2
    ${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}" --query "
        SELECT k FROM $table WHERE k % 100000 < 50 ORDER BY k LIMIT 3
        SETTINGS $SETTINGS, use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 0,
            max_threads = 1, max_parsing_threads = 1"
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(v) FROM $table WHERE k % 100000 < 50 SETTINGS $SETTINGS"
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(v) FROM $table WHERE k % 100000 < 50 SETTINGS use_query_condition_cache = 0"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT ProfileEvents['ParquetTopKSkippedRowGroups'] > 0
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}'"
}

# A top-K read by a `String` column skips row groups by their statistics alone, so their row blocks were never
# checked against the filter and must not be stored as not matching. The last line checks that row groups were skipped.
function run_top_k_statistics()
{
    local table=$1 tag=$2
    ${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}" --query "
        SELECT s FROM $table WHERE k > 0 ORDER BY s LIMIT 3
        SETTINGS $SETTINGS, use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_variable_length_types = 0,
            query_plan_max_limit_for_top_k_optimization = 0, max_threads = 1, max_parsing_threads = 1"
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM $table WHERE k > 0 SETTINGS $SETTINGS"
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM $table WHERE k > 0 SETTINGS use_query_condition_cache = 0"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT ProfileEvents['ParquetTopKSkippedRowGroups'] > 0
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${tag}'"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t (k UInt64, v UInt64)
    ENGINE = File(Parquet, '${CLICKHOUSE_DATABASE}/05331_query_condition_cache.parquet')
    SETTINGS output_format_parquet_row_group_size = 100000"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t SELECT number, number * 2 FROM numbers(1000001)"
# The cache is used only for a file whose modification time has settled.
touch -d '2020-01-01 00:00:00' "$DATA_FILE"

echo "File"
run t "k % 100000 < 100" file "max_threads = 1"
check_second_run file
# The rows that the progress expects are only those of the blocks that are read.
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(v) FROM t WHERE k % 100000 < 100 SETTINGS $SETTINGS, max_threads = 1 FORMAT JSONEachRowWithProgress" \
    | grep -o '"total_rows_to_read":"[0-9]*"' | tail -n 1
run t "k IN (5, 99999, 500000)" in

# With several threads, a single file is split between sources that each read some of its row groups.
echo "File, read by several sources"
run t "k % 100000 < 99" split "max_threads = 4"
check_second_run split
${CLICKHOUSE_CLIENT} --query "
    SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT count(), sum(v) FROM t WHERE k % 100000 < 99 SETTINGS $SETTINGS, max_threads = 4)
    WHERE explain LIKE '%File × %'"

echo "File, rewritten so that the skipped blocks match"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t SELECT number + 50000, number * 2 FROM numbers(1000001) SETTINGS engine_file_truncate_on_insert = 1"
touch -d '2020-01-02 00:00:00' "$DATA_FILE"
run t "k % 100000 < 100" rewrite

echo "File, TopN read first"
run_top_k t file_top_k

echo "S3"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ts (k UInt64, v UInt64)
    ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_DATABASE}_05331_query_condition_cache.parquet', format = Parquet)
    SETTINGS output_format_parquet_row_group_size = 100000, output_format_parquet_compression_method = 'none'"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ts SELECT number, number * 2 FROM numbers(1000001) SETTINGS s3_truncate_on_insert = 1"
run ts "k % 100000 < 100" s3 "max_threads = 1"
check_second_run s3

# With several threads, one object of at least 8 MiB is split between sources that each read some of its row groups.
echo "S3, read by several sources"
run ts "k % 100000 < 99" s3_split "max_threads = 4, max_threads_min_free_memory_per_thread = 0"
check_second_run s3_split
${CLICKHOUSE_CLIENT} --query "
    SELECT countIf(ProfileEvents['ObjectStorageReadObjects'] > 1)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND startsWith(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}_s3_split_')"

# Such a count reads no file, so there are no row blocks to store.
echo "S3, count from the cached number of rows"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ts SETTINGS $SETTINGS"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ts WHERE 1 = 1 AND length(_path) > 3 SETTINGS $SETTINGS"

echo "S3, TopN read first"
run_top_k ts s3_top_k

echo "File, statistics-only top-K read first"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE tf_strings (s String, k UInt64)
    ENGINE = File(Parquet, '${CLICKHOUSE_DATABASE}/05331_query_condition_cache_strings.parquet')
    SETTINGS output_format_parquet_row_group_size = 16384"
${CLICKHOUSE_CLIENT} --query "INSERT INTO tf_strings SELECT leftPad(toString(number), 8, '0'), number % 7 FROM numbers(131072)"
touch -d '2020-01-01 00:00:00' "$STRINGS_FILE"
run_top_k_statistics tf_strings file_top_k_statistics

echo "S3, statistics-only top-K read first"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ts_strings (s String, k UInt64)
    ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_DATABASE}_05331_query_condition_cache_strings.parquet', format = Parquet)
    SETTINGS output_format_parquet_row_group_size = 16384"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO ts_strings SELECT leftPad(toString(number), 8, '0'), number % 7 FROM numbers(131072) SETTINGS s3_truncate_on_insert = 1"
run_top_k_statistics ts_strings s3_top_k_statistics

# The footer is edited to claim 1, 2^63 - 1 and 2^63 - 1 rows; the last two row groups are skipped by their statistics.
echo "File, row counts adding up to more than Int64"
CORRUPT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_row_counts.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT number + 1 AS x FROM numbers(3) SETTINGS output_format_parquet_row_group_size = 1 FORMAT Parquet" > "$CORRUPT_FILE"
python3 - "$CORRUPT_FILE" <<'PYEOF'
import struct, sys

def varint(buf, pos):
    r = s = 0
    while True:
        b = buf[pos]; pos += 1; r |= (b & 0x7F) << s; s += 7
        if not b & 0x80: return r, pos

def walk(buf, pos, ct, path, out):
    """Skips one Thrift compact protocol value of type `ct`; out[path] = (value start, end)."""
    start = pos
    if ct == 3: pos += 1
    elif ct in (4, 5, 6): pos = varint(buf, pos)[1]
    elif ct == 7: pos += 8
    elif ct == 8: n, pos = varint(buf, pos); pos += n
    elif ct in (9, 10):
        h = buf[pos]; pos += 1; n = h >> 4
        if n == 15: n, pos = varint(buf, pos)
        for i in range(n): pos = pos + 1 if h & 15 in (1, 2) else walk(buf, pos, h & 15, path + (i,), out)
    elif ct == 12:
        fid = 0
        while buf[pos]:
            h = buf[pos]; pos += 1
            if h >> 4: fid += h >> 4
            else: u, pos = varint(buf, pos); fid = (u >> 1) ^ -(u & 1)
            pos = walk(buf, pos, h & 15, path + (fid,), out)
        pos += 1
    elif ct not in (1, 2): raise ValueError(ct)
    out[path] = (start, pos)
    return pos

buf = open(sys.argv[1], "rb").read()
off = len(buf) - 8 - struct.unpack("<I", buf[-8:-4])[0]
footer = buf[off:-8]
# FileMetaData.row_groups[g].num_rows = 2^63 - 1, a zigzag varint.
for g in (1, 2):
    out = {}; walk(footer, 0, 12, (), out)
    start, end = out[(4, g, 3)]
    footer = footer[:start] + b"\xfe" + b"\xff" * 8 + b"\x01" + footer[end:]
open(sys.argv[1], "wb").write(buf[:off] + footer + struct.pack("<I", len(footer)) + b"PAR1")
PYEOF
touch -d '2020-01-01 00:00:00' "$CORRUPT_FILE"
${CLICKHOUSE_LOCAL} --query "
    SELECT count(), sum(x) FROM file('$CORRUPT_FILE', Parquet) WHERE x = 1 SETTINGS $SETTINGS, max_threads = 1"
rm -f "$CORRUPT_FILE"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ts"
${CLICKHOUSE_CLIENT} --query "DROP TABLE tf_strings"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ts_strings"
rm -f "$DATA_FILE" "$STRINGS_FILE"
