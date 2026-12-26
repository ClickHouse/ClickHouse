#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# The parquet schema of a file to register is untrusted: its depth is bounded by `max_parser_depth`, like in the parquet
# reader, rather than recursed over without a limit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_deep"
TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1"

trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"' EXIT

# A column of 30 nested tuples, which is not in the table.
TYPE="Int32"
VALUE="toInt32(1)"
for _ in $(seq 30); do
    TYPE="Tuple(x ${TYPE})"
    VALUE="tuple(${VALUE})"
done

$CH --query "CREATE TABLE ${TABLE} (id Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}import"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}import/deep.parquet') SELECT toInt32(1) AS id, ${VALUE}::${TYPE} AS d"

$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/deep.parquet') SETTINGS max_parser_depth = 20" 2>&1 \
    | grep -m1 -o "nested deeper than the limit (20)"
$CH --query "SELECT count() FROM ${TABLE}"

# Within the limit, the column is ignored as any other column that is not in the table.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/deep.parquet')" | grep files_registered
$CH --query "SELECT id FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE} SYNC"
