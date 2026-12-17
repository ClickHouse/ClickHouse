#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# A file that lacks an optional top-level struct is rejected unless `allow_missing_columns = 1`, also when every
# descendant of the struct is a list or a map, so that the struct has no primitive leaf to be found by its column path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_missing_struct"
TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1"

trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"' EXIT

$CH --query "CREATE TABLE ${TABLE} (id Int32, s Nullable(Tuple(items Array(Int32)))) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}import"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}import/f.parquet') SELECT toInt32(1) AS id"

$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/f.parquet')" 2>&1 \
    | grep -m1 -o "lacks column 's' present in the table schema"
$CH --query "SELECT count() FROM ${TABLE}"

$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/f.parquet', allow_missing_columns = 1)" | grep files_registered
$CH --query "SELECT count(), sum(id) FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE} SYNC"
