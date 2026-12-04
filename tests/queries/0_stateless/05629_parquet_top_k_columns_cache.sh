#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet support is not built in fast-test images

# ORDER BY ... LIMIT over a Parquet file with many row groups, with the row groups served from the columns cache:
# the top-K threshold is checked again when a row group is delivered, which must not lose rows of the result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT intDiv(sipHash64(number) % 100000, 7) AS v, toString(number) AS s
    FROM numbers(100000)
    SETTINGS output_format_parquet_row_group_size = 1000, max_block_size = 1000, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached: its version token identifies its content only then.
touch -d '1 minute ago' "${FILE_PATH}"

SETTINGS="max_threads = 16, max_parsing_threads = 16, use_top_k_dynamic_filtering = 1, input_format_parquet_use_native_reader_v3 = 1"
CACHE_SETTINGS="use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1"

function query()
{
    # $1 - file, $2 - ORDER BY, $3 - settings.
    echo "SELECT v, s FROM file('$1') ORDER BY $2 LIMIT 5 SETTINGS ${SETTINGS}, $3;"
}

echo "without the cache"
$CLICKHOUSE_CLIENT -q "$(query "${FILE}" "v, s" "use_columns_cache = 0") $(query "${FILE}" "v DESC, s" "use_columns_cache = 0")"

# The columns cache of the server is shared with the tests running in parallel, which can evict the entries of this
# test or make the cache admit only a few of them. So the reads with the cache run in one `clickhouse-local` process,
# which has a cache of its own. The first read only writes to it, so every lookup of the warm reads has to be a hit.
WARM_READS=""
i=0
for order in "v, s" "v DESC, s"; do
    for _ in 1 2 3; do
        i=$((i + 1))
        WARM_READS+="$(query "${FILE_PATH}" "${order}" "${CACHE_SETTINGS}")"
        WARM_READS+=" INSERT INTO hits SELECT ${i}, sumIf(value, event = 'ColumnsCacheHits') FROM system.events;"
    done
done

echo "with the cache, three times"
$CLICKHOUSE_LOCAL -q "
    CREATE TABLE hits (i UInt8, total UInt64) ENGINE = Memory;
    SELECT sum(v), sum(length(s)) FROM file('${FILE_PATH}')
    SETTINGS ${SETTINGS}, use_columns_cache = 1, enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 1
    FORMAT Null;
    ${WARM_READS}
    SELECT 'each warm read hits the columns cache, and no lookup misses it';
    SELECT i, total > lagInFrame(total, 1, 0) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM hits ORDER BY i;
    SELECT sumIf(value, event = 'ColumnsCacheMisses') FROM system.events;"

rm -f "${FILE_PATH}"
