#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (a Int64, b Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY (a, b)
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (0, 1), (1, 0), (1, 3)"

echo "--- both fields take one value of randConstant, so the target is (0, 0) or (1, 1) ---"
for _ in {1..20}; do
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DROP PARTITION tuple(randConstant() % 2, randConstant() % 2)"
done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE}"

echo "--- a field that untuple expands to no value or to several values ---"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DROP PARTITION tuple(untuple((1, 3)), untuple(tuple()))" 2>&1 | grep -o 'INVALID_PARTITION_VALUE' | head -1
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DROP PARTITION tuple(untuple(tuple()), 3)" 2>&1 | grep -o 'INVALID_PARTITION_VALUE' | head -1
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE}"

echo "--- drop (1, 3) ---"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DROP PARTITION tuple(1, 3)"
${CLICKHOUSE_CLIENT} --query "SELECT a, b FROM ${TABLE} ORDER BY a, b"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_literal"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (s String, n Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY (s, n)
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES ('true', 1), ('1', 1)"

echo "--- the literal true is a Bool and names the partition 'true' ---"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DROP PARTITION tuple(true, 0 + 1)"
${CLICKHOUSE_CLIENT} --query "SELECT s FROM ${TABLE}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
