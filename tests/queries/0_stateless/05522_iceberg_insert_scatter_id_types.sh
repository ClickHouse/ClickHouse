#!/usr/bin/env bash
# Tags: no-fasttest
# With `iceberg_insert_max_partitions` at most 65536 (16-bit partition ids) and above it (64-bit ids), an Iceberg insert writes every row, one partition per file.
# An insert over the limit fails and writes nothing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PREFIX="t_${CLICKHOUSE_DATABASE}_${RANDOM}"

cleanup()
{
    for max_partitions in 100 100000; do
        ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE_PREFIX}_${max_partitions}"
        rm -rf "${USER_FILES_PATH}/${TABLE_PREFIX}_${max_partitions}/"
    done
}
trap cleanup EXIT

for max_partitions in 100 100000; do
    TABLE="${TABLE_PREFIX}_${max_partitions}"
    TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${TABLE} (p Int64, k Int64, s String, n Nullable(Int64))
        ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
        PARTITION BY (p)
    "

    # `arrayJoin` keeps all rows in one chunk regardless of `max_block_size`.
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_insert_max_partitions="${max_partitions}" --query "
        INSERT INTO ${TABLE}
        SELECT x % 20, x, toString(x), if(x % 3 = 0, NULL, x) FROM (SELECT arrayJoin(range(200)) AS x)
    "

    echo "iceberg_insert_max_partitions = ${max_partitions}"
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(k), sum(p * k), count(n), sum(length(s)) FROM ${TABLE}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT max(partitions_in_file), uniqExact(file_partition)
        FROM (SELECT uniqExact(p) AS partitions_in_file, any(p) AS file_partition FROM ${TABLE} GROUP BY _path)
    "
done

echo "101 partitions at iceberg_insert_max_partitions = 100"
ERROR=$(${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_insert_max_partitions=100 --query "
    INSERT INTO ${TABLE_PREFIX}_100 SELECT x, x, toString(x), x FROM (SELECT arrayJoin(range(101)) AS x)
" 2>&1)
echo "${ERROR}" | grep -o "Too many partitions per insert operation: [0-9]*. The maximum allowed number of partitions is [0-9]*" | head -1
echo "${ERROR}" | grep -o "BAD_ARGUMENTS" | head -1
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE_PREFIX}_100"
