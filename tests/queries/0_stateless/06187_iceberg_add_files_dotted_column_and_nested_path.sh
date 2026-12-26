#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# The parquet reader names a nested column by its dotted path, so a file with a top-level column `s.a` and a struct `s`
# with a field `a` has two columns `s.a`. Such a file is ambiguous and must not be registered: every read of the column
# would fail.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_dotted"
TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1"

trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"' EXIT

$CH --query "CREATE TABLE ${TABLE} (\`s.a\` Nullable(Int32)) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}import"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}import/both.parquet')
    SELECT toNullable(toInt32(7)) AS \`s.a\`, tuple(toNullable(toInt32(8)))::Tuple(a Nullable(Int32)) AS s"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}import/dotted.parquet') SELECT toNullable(toInt32(9)) AS \`s.a\`"

$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/both.parquet')" 2>&1 \
    | grep -m1 -o "has more than one column 's.a', which is ambiguous"
$CH --query "SELECT count() FROM ${TABLE}"

# A file with only the top-level column is registered and readable.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/dotted.parquet')" | grep files_registered
$CH --query "SELECT \`s.a\` FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE} SYNC"
