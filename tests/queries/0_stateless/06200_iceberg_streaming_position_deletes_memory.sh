#!/usr/bin/env bash
# Tags: no-fasttest, no-random-settings
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-random-settings: the memory of a read depends on the block sizes of the Parquet reader.

# Issue 141875: the streaming position delete transform keeps the positions of each pending chunk without their `file_path` column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
# A directory of 128 bytes makes every `file_path` value of the delete files that much longer.
LONG_DIRECTORY=$(printf 'x%.0s' {1..128})

# One data file, then 20 position delete files of 40000 positions each.
DELETES=$(for remainder in {0..19}; do echo "ALTER TABLE t DELETE WHERE id % 25 = ${remainder};"; done)
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg 1 --query "
    CREATE TABLE t (id Int64, v Int64) ENGINE = IcebergLocal('${LAKE}/${LONG_DIRECTORY}/t/', 'Parquet');
    INSERT INTO t SELECT number, number FROM numbers(1000000) SETTINGS max_insert_threads = 1;
    ${DELETES}
    SELECT content, count(), sum(record_count)
    FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't' GROUP BY content ORDER BY content;
"
echo "expected: $(${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(number) FROM numbers(1000000) WHERE number % 25 >= 20")"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(v) FROM t
    SETTINGS max_threads = 1, use_roaring_bitmap_iceberg_positional_deletes = 0, max_memory_usage = '100Mi'"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(v) FROM t
    SETTINGS max_threads = 1, use_roaring_bitmap_iceberg_positional_deletes = 1, max_memory_usage = '100Mi'"

rm -rf "${LAKE}"
