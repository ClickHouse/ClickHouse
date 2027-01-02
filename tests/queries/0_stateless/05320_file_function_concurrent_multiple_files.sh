#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet is not available in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WRITERS=16
# `async_insert = 0`: otherwise the concurrent inserts are batched into one and do not race for a file name.
DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES:?}/${DIR:?}"' EXIT
rm -rf "${CLICKHOUSE_USER_FILES:?}/${DIR:?}"

FILE="file('${DIR}/data.parquet', 'Parquet', 'x UInt64, y String')"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION ${FILE} VALUES (0, 'base')"

for i in $(seq 1 $WRITERS); do
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION ${FILE}
        SETTINGS engine_file_allow_create_multiple_files = 1,
                 engine_file_truncate_on_insert = 0,
                 async_insert = 0
        VALUES ($i, 'w$i')" &
done
wait

$CLICKHOUSE_CLIENT -q "SELECT count() FROM file('${DIR}/*.parquet', 'Parquet', 'x UInt64, y String')"
$CLICKHOUSE_CLIENT -q "SELECT uniqExact(_file) FROM file('${DIR}/*.parquet', 'Parquet', 'x UInt64, y String')"

# No seed insert: the base file does not exist, and a slow writer keeps it empty while the others start.
# Every writer must still get its own file.
FILE2="file('${DIR}/noseed/data.parquet', 'Parquet', 'x UInt64')"
SETTINGS="engine_file_allow_create_multiple_files = 1, engine_file_truncate_on_insert = 0, async_insert = 0"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION ${FILE2}
    SELECT toUInt64(number + sleepEachRow(0.01)) FROM numbers(100)
    SETTINGS ${SETTINGS}, max_block_size = 1" &
for i in $(seq 1 $WRITERS); do
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION ${FILE2} SETTINGS ${SETTINGS} VALUES (1000)" &
done
wait

$CLICKHOUSE_CLIENT -q "
    SELECT count(), uniqExact(_file), sum(x)
    FROM file('${DIR}/noseed/*.parquet', 'Parquet', 'x UInt64')
    SETTINGS use_cache_for_count_from_files = 0"
