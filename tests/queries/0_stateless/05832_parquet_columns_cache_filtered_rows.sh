#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas
# Random settings limits: output_format_parquet_data_page_size=(1048576, None); output_format_parquet_compression_method=('zstd', 'zstd')
# no-fasttest: Parquet support is not built in fast-test images
# no-parallel: the columns cache is system-wide, and the test drops it to reset its admission control
# no-parallel-replicas: profile events are not available on the second replica

# A Parquet column read after a `PREWHERE` step is cached under the set of rows that passed the earlier steps: a later
# read of the same rows takes it from the cache, and every query returns what it returns without the cache.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

# Two row groups, NULLs in `n` every 1000 rows, 1000 distinct values in `t`, `g` a copy of `f`.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS k, number % 7 AS f, toString(number * 7919) AS s, if(number % 1000 = 999, NULL, number) AS n, toInt16(number % 300) AS w,
        concat(repeat('x', 40), toString(number % 1000)) AS t, [toUInt8(number % 3)] AS a, number % 7 AS g
    FROM numbers(300000)
    SETTINGS output_format_parquet_row_group_size = 200000, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}"

SOURCE="file('${FILE}', Parquet, 'k UInt64, f UInt64, s String, n Nullable(UInt64), w Int16, t String, a Array(UInt8)')"
SOURCE_NOT_NULL="file('${FILE}', Parquet, 'k UInt64, f UInt64, s String, n UInt64, w Int16, t String, a Array(UInt8)')"
SETTINGS="enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1, columns_cache_max_bytes_to_write_to_cache = 0, columns_cache_max_estimated_bytes_to_write_to_cache = 0, optimize_move_to_prewhere = 1, use_query_condition_cache = 0"

# Other tests may have lowered the admission probability of the cache; dropping the cache resets it.
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"

# Once without the cache, then three times with it: the first read writes the columns, the next ones read them.
# Prints each distinct result with the number of runs that returned it.
check()
{
    for USE_CACHE in 0 1 1 1; do
        $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_${USE_CACHE}" -q "$2 SETTINGS ${SETTINGS}, use_columns_cache = ${USE_CACHE}${3:+, $3}"
    done | sort | uniq -c | sed -e "s/^ *\([0-9]*\) /$1\t\1\t/"
}

check "f = 3" "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 3"
check "f = 5" "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 5"
# Every column a read looks up is taken from the cache by the next read of the same rows.
for RUN in write read; do
    MODE="${SETTINGS}"
    [ "${RUN}" = read ] && MODE="${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}"
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_all_hits_${RUN}" -q "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 2 SETTINGS ${MODE}, use_columns_cache = 1" > /dev/null
done
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'all hits', sumIf(ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_write') > 0,
        sumIf(ProfileEvents['ParquetFilteredColumnsCacheHits'], log_comment LIKE '%_read')
            = sumIf(ProfileEvents['ParquetFilteredColumnsCacheHits'] + ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_write'),
        sumIf(ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_read')
    FROM system.query_log
    WHERE log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_all_hits_write', '${CLICKHOUSE_TEST_UNIQUE_NAME}_all_hits_read') AND type = 'QueryFinish'
        AND current_database = currentDatabase()"
check "two steps" "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 3 AND w > 100"
# The same rows selected by two different conditions.
check "same rows 1" "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 3 AND k % 2 = 0"
check "same rows 2" "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE k % 7 = 3 AND k % 2 = 0"
# The same rows under a third condition, on `k` alone and read-only: only `s` and `w` are looked up, and only the
# entries the two reads above wrote under other conditions can serve them.
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_same_rows_3" -q "SELECT count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE k % 14 = 10 SETTINGS ${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1" | sed -e "s/^/same rows 3\t/"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'same rows 3 hits', sum(ProfileEvents['ParquetFilteredColumnsCacheHits']) > 0
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_same_rows_3' AND type = 'QueryFinish' AND current_database = currentDatabase()"
# The rows of `f = 3` selected by `g`, of which nothing is cached, by a read that writes nothing and asks for small
# blocks: its row groups are cut into the same subgroups as by the read that wrote the entries.
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_other_column" -q "SELECT count(), sum(cityHash64(s)), sum(w) FROM file('${FILE}', Parquet, 'g UInt64, s String, w Int16') WHERE g = 3 SETTINGS ${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1, input_format_parquet_max_block_size = 1000" | sed -e "s/^/other column\t/"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'other column hits', sum(ProfileEvents['ParquetFilteredColumnsCacheHits']) > 0, sum(ProfileEvents['ParquetFilteredColumnsCacheMisses'])
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_other_column' AND type = 'QueryFinish' AND current_database = currentDatabase()"
# Here the only column that could be cached under its rows is in the first step, which is decoded for all rows: a read
# that writes nothing is read in the blocks the settings ask for.
$CLICKHOUSE_CLIENT -q "SELECT 'first step only', max(blockSize()) <= 1000, sum(a[1]) FROM file('${FILE}', Parquet, 'g UInt64, a Array(UInt8)') WHERE g = 3 SETTINGS ${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1, input_format_parquet_max_block_size = 1000"
# A nondeterministic filter: the values of the columns read after it belong to the rows of `k` read before it.
check "rand" "SELECT countIf(w != toInt16(k % 300)), countIf(s != toString(k * 7919)), count() > 0 FROM ${SOURCE} WHERE f = 3 AND k % 2 = 0 AND rand() % 2 = 0"
# NULLs replaced with the `DEFAULT` expression of `n`: the read reports them as missing values for the expression to fill
# in, which the cache does not keep, so `n` is not cached and every run returns the `DEFAULT` values.
check "default expression" "SELECT count(), sum(n), countIf(n = 42) FROM file('${FILE}', Parquet, 'f UInt64, n UInt64 DEFAULT 42') WHERE f = 3" "input_format_null_as_default = 1"
# NULLs replaced with defaults in the rows that pass, and NULLs only in the rows that do not.
check "null as default" "SELECT count(), sum(n), countIf(n = 0) FROM ${SOURCE_NOT_NULL} WHERE f = 3" "input_format_null_as_default = 1"
check "nulls rejected" "SELECT count(), sum(n) FROM ${SOURCE_NOT_NULL} WHERE f = 3 AND k % 1000 != 999" "input_format_null_as_default = 0"
check "nullable" "SELECT count(), sum(n), countIf(n IS NULL) FROM ${SOURCE} WHERE f = 4"

# A read that cannot write to the cache decodes a string column of `PREWHERE` with the filter of its condition, but still
# takes it from the entries another read has written. Once without the cache, once writing, then three times read-only.
# The order of the steps is fixed: a step moved to the front decodes its column for all rows.
check_read_only()
{
    for RUN in 0 1 2 2 2; do
        case $RUN in
            0) MODE="${SETTINGS}, use_columns_cache = 0" ;;
            1) MODE="${SETTINGS}, use_columns_cache = 1" ;;
            2) MODE="${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1" ;;
        esac
        $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_$1_${RUN}" -q "$2 SETTINGS ${MODE}, apply_string_filters_during_scan = 1, allow_reorder_prewhere_conditions = 1, parquet_adaptive_prewhere_step_order = 0"
    done | sort | uniq -c | sed -e "s/^ *\([0-9]*\) /$1\t\1\t/"
}

# `t` is the only input of the last step, so it is also decoded as dictionary indexes, except where few rows pass (from
# `k = 100000`) and the dictionary does not pay off.
check_read_only "V1" "SELECT count(), sum(cityHash64(t)) FROM ${SOURCE} PREWHERE f + if(k < 100000 OR k % 11 = 0, 0, 100) = 3 AND t LIKE '%x77%'"
# The last step reads an array, which is never cached.
check_read_only "V2" "SELECT count(), sum(cityHash64(t)) FROM ${SOURCE} PREWHERE f = 3 AND t LIKE '%x77%' AND a[1] < 2"

# The estimate a read is charged before reading counts the columns decoded for all rows, here `f`, but not `s`, which is
# cached by the rows that pass: under a limit that `f` and `s` together exceed, the second read takes `s` from the cache.
ESTIMATE_LIMIT=$($CLICKHOUSE_CLIENT -q "
    SELECT sumIf(c.total_uncompressed_size, c.name = 'f') + intDiv(sumIf(c.total_uncompressed_size, c.name = 's'), 2)
    FROM file('${FILE}', ParquetMetadata) ARRAY JOIN columns AS c")
for RUN in 1 2; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_estimate_${RUN}" -q "SELECT count(), sum(cityHash64(s)) FROM file('${FILE}', Parquet, 'f UInt64, s String') WHERE f = 6 SETTINGS ${SETTINGS/columns_cache_max_estimated_bytes_to_write_to_cache = 0/columns_cache_max_estimated_bytes_to_write_to_cache = ${ESTIMATE_LIMIT}}, use_columns_cache = 1"
done | sort | uniq -c | sed -e "s/^ *\([0-9]*\) /estimate\t\1\t/"
# In a row group whose statistics show that every row passes `PREWHERE`, the step does not run, so `w` is decoded for all
# rows and charged in full: under a limit below its size, it is not written. `k` is cached whole first, so that it is
# not charged.
$CLICKHOUSE_CLIENT -q "SELECT sum(k) FROM ${SOURCE} SETTINGS ${SETTINGS}, use_columns_cache = 1" > /dev/null
ALL_PASS_LIMIT=$($CLICKHOUSE_CLIENT -q "
    SELECT intDiv(sumIf(c.total_uncompressed_size, c.name = 'w'), 2) FROM file('${FILE}', ParquetMetadata) ARRAY JOIN columns AS c")
for RUN in 1 2; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_all_pass_${RUN}" -q "SELECT count(), sum(w), sum(k) FROM file('${FILE}', Parquet, 'k UInt64, w Int16') WHERE k < 1000000 SETTINGS ${SETTINGS/columns_cache_max_estimated_bytes_to_write_to_cache = 0/columns_cache_max_estimated_bytes_to_write_to_cache = ${ALL_PASS_LIMIT}}, use_columns_cache = 1, input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, max_threads = 1"
done | sort | uniq -c | sed -e "s/^ *\([0-9]*\) /all pass\t\1\t/"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'all pass', sum(ProfileEvents['ParquetRowGroupsFullyMatchingPrewhere']) > 0,
        (SELECT count() FROM system.columns_cache WHERE endsWith(part, '${FILE}') AND column = 'w' AND rows = row_end - row_begin)
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_all_pass_2' AND type = 'QueryFinish' AND current_database = currentDatabase()"
# Nor is such a row group cut into whole chunks for lookups by rows that cannot happen there.
$CLICKHOUSE_CLIENT -q "SELECT 'all pass blocks', max(blockSize()) <= 1000, count(), sum(w) FROM file('${FILE}', Parquet, 'k UInt64, w Int16') WHERE k < 1000000 SETTINGS ${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1, input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, input_format_parquet_max_block_size = 1000"
# The columns read after a nondeterministic step are neither looked up nor written by their rows.
for RUN in 1 2; do
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_rand_step" -q "SELECT count() > 0, countIf(w != toInt16(k % 300)) FROM file('${FILE}', Parquet, 'k UInt64, f UInt64, w Int16') PREWHERE f = 3 AND rand() % 2 = 0 SETTINGS ${SETTINGS}, use_columns_cache = 1"
done | sort | uniq -c | sed -e "s/^ *\([0-9]*\) /rand step\t\1\t/"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), sum(ProfileEvents['ParquetFilteredColumnsCacheHits']) > 0,
        sum(ProfileEvents['ParquetFilteredColumnsCacheMisses']) > 0
    FROM system.query_log
    WHERE log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_estimate_2', '${CLICKHOUSE_TEST_UNIQUE_NAME}_rand_step') AND type = 'QueryFinish'
        AND current_database = currentDatabase()
    GROUP BY log_comment ORDER BY log_comment"

# With `s` and `w` cached whole, no column of this read is taken by its rows: a read that writes nothing is read in the
# blocks the settings ask for.
$CLICKHOUSE_CLIENT -q "SELECT sum(cityHash64(s)), sum(w) FROM ${SOURCE} SETTINGS ${SETTINGS}, use_columns_cache = 1" > /dev/null
$CLICKHOUSE_CLIENT -q "SELECT 'whole columns', max(blockSize()) <= 1000, count(), sum(cityHash64(s)), sum(w) FROM ${SOURCE} WHERE f = 3 SETTINGS ${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}, use_columns_cache = 1, input_format_parquet_max_block_size = 1000"

# A row group that the column index leaves only in part is read in the blocks the settings ask for, by a read that writes
# and by one that does not, so the second one finds every column that the first one wrote.
PARTIAL="${CLICKHOUSE_TEST_UNIQUE_NAME}_partial.parquet"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${PARTIAL}', Parquet)
    SELECT number AS k, toString(number * 7919) AS s FROM numbers(200000)
    SETTINGS output_format_parquet_row_group_size = 200000, output_format_parquet_row_group_size_bytes = 536870912,
        output_format_parquet_data_page_size = 8192, output_format_parquet_batch_size = 1024, output_format_parquet_write_page_index = 1, engine_file_truncate_on_insert = 1"
touch -d "1 minute ago" "${USER_FILES_PATH}/${PARTIAL}"
for RUN in write read; do
    MODE="${SETTINGS}"
    [ "${RUN}" = read ] && MODE="${SETTINGS/enable_writes_to_columns_cache = 1/enable_writes_to_columns_cache = 0}"
    $CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_partial_${RUN}" -q "SELECT 'partial', max(blockSize()) <= 1000, count(), sum(cityHash64(s)) FROM file('${PARTIAL}', Parquet, 'k UInt64, s String') WHERE k >= 30000 AND k < 150000 AND k % 3 = 0 SETTINGS ${MODE}, use_columns_cache = 1, input_format_parquet_max_block_size = 1000, input_format_parquet_page_filter_push_down = 1, input_format_parquet_filter_push_down = 1"
done
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'partial hits', sumIf(ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_write') > 0,
        sumIf(ProfileEvents['ParquetFilteredColumnsCacheHits'], log_comment LIKE '%_read')
            = sumIf(ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_write'),
        sumIf(ProfileEvents['ParquetFilteredColumnsCacheMisses'], log_comment LIKE '%_read')
    FROM system.query_log
    WHERE log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_partial_write', '${CLICKHOUSE_TEST_UNIQUE_NAME}_partial_read') AND type = 'QueryFinish'
        AND current_database = currentDatabase()"

echo "--- the cache was used"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT sum(ProfileEvents['ParquetFilteredColumnsCacheHits']) > 0, sum(ProfileEvents['ParquetFilteredColumnsCacheMisses']) > 0
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_1' AND type = 'QueryFinish' AND current_database = currentDatabase()"

echo "--- the read-only reads took the filtered string column from the cache"
$CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''),
        sum(ProfileEvents['ParquetFilteredColumnsCacheHits']) > 0, sum(ProfileEvents['StringValueFilterValuesChecked']) = 0
    FROM system.query_log
    WHERE log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_V1_2', '${CLICKHOUSE_TEST_UNIQUE_NAME}_V2_2') AND type = 'QueryFinish'
        AND current_database = currentDatabase()
    GROUP BY log_comment ORDER BY log_comment"

echo "--- an entry of the rows that passed holds fewer rows than its range"
$CLICKHOUSE_CLIENT -q "
    SELECT countIf(rows > row_end - row_begin) = 0, countIf(rows < row_end - row_begin) > 0
    FROM system.columns_cache WHERE endsWith(part, '${FILE}')"

rm -f "${FILE_PATH}" "${USER_FILES_PATH}/${PARTIAL}"
