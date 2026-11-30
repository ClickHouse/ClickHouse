#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Compaction rewrites a manifest that holds several data files; each rewritten entry must carry the
# statistics of its own file, not those accumulated over every file of the manifest.

TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/t/"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}" 2>/dev/null' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --optimize_trivial_count_query=1"

${CLIENT} --query "
    CREATE TABLE t (id Int32, n Nullable(Int32))
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS allow_experimental_iceberg_compaction = 0"

${CLIENT} --query "
    INSERT INTO t SELECT number, if(number % 3 = 0, NULL, toInt32(number)) FROM numbers(6)
    SETTINGS iceberg_insert_max_rows_in_data_file = 3, max_insert_threads = 1, max_threads = 1,
        max_block_size = 3, max_insert_block_size = 3, min_insert_block_size_rows = 3, min_insert_block_size_bytes = 0"

echo '--- one insert, two data files'
${CLIENT} --query "
    SELECT record_count, null_value_counts[2] FROM system.iceberg_files
    WHERE database = currentDatabase() AND table = 't' AND content = 'DATA'
    ORDER BY ALL"

${CLIENT} --mutations_sync=2 --query "ALTER TABLE t DELETE WHERE id % 3 = 2"
${CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE t"

echo '--- per-file record and null counts after compaction'
${CLIENT} --query "
    SELECT record_count, null_value_counts[2] FROM system.iceberg_files
    WHERE database = currentDatabase() AND table = 't' AND content = 'DATA'
    ORDER BY ALL"

echo '--- aggregates with and without the manifest statistics'
${CLIENT} --optimize_trivial_min_max_query=1 --query "SELECT min(n), max(n), count(n), count() FROM t"
${CLIENT} --optimize_trivial_min_max_query=0 --query "SELECT min(n), max(n), count(n), count() FROM t"
