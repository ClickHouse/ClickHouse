#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet is not available in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WRITERS=8
DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES:?}/${DIR:?}"' EXIT
rm -rf "${CLICKHOUSE_USER_FILES:?}/${DIR:?}"

# `async_insert = 0`: otherwise the concurrent inserts are batched into one and do not race for a file name.
SETTINGS="engine_file_allow_create_multiple_files = 1, engine_file_truncate_on_insert = 0, async_insert = 0"

# Concurrent partitioned inserts into the same partition: a slow writer keeps the partition file empty while
# the others start. Every writer must get its own file, and all of them must stay readable.
FILE="file('${DIR}/partitioned/data_{_partition_id}.parquet', 'Parquet', 'x UInt64')"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION ${FILE} PARTITION BY 1
    SELECT toUInt64(number + sleepEachRow(0.01)) FROM numbers(100)
    SETTINGS ${SETTINGS}, max_block_size = 1" &
for _ in $(seq 1 $WRITERS); do
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION ${FILE} PARTITION BY 1 SETTINGS ${SETTINGS} VALUES (1000)" &
done
wait

$CLICKHOUSE_CLIENT -q "
    SELECT count(), uniqExact(_file), sum(x)
    FROM file('${DIR}/partitioned/*.parquet', 'Parquet', 'x UInt64')
    SETTINGS use_cache_for_count_from_files = 0"

# An occupied candidate that cannot be opened for writing - here a directory at a suffixed name - is skipped.
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${DIR}/occupied/data.parquet', 'Parquet', 'x UInt64') SETTINGS async_insert = 0 VALUES (1)"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${DIR}/occupied/data.1.parquet/keep.tsv', 'TSV', 'x UInt64') SETTINGS async_insert = 0 VALUES (99)"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${DIR}/occupied/data.parquet', 'Parquet', 'x UInt64') SETTINGS ${SETTINGS} VALUES (2)"
$CLICKHOUSE_CLIENT -q "
    SELECT _file, x FROM file('${DIR}/occupied/*.parquet', 'Parquet', 'x UInt64')
    ORDER BY _file
    SETTINGS use_cache_for_count_from_files = 0"
