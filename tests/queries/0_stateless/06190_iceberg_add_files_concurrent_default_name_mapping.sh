#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-parallel: pauses `add_files` on a server-wide failpoint, which an `add_files` of another test could hit
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# Two concurrent `add_files` on a table without the `schema.name-mapping.default` property both set the same default
# name mapping. The one that loses the metadata race must retry and register its file, not fail because the winner
# added that property.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=iceberg_add_files_pause_before_commit
TABLE="t_${CLICKHOUSE_DATABASE}_concurrent_mapping"
TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}data/import"
# Files written by `file` have no parquet field ids, so they are read through the default name mapping.
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}data/import/a.parquet') SELECT toInt32(1) AS x"
$CH --query "INSERT INTO FUNCTION file('${TABLE_PATH}data/import/b.parquet') SELECT toInt32(2) AS x"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"

# The first command stops before its commit, after it checked its file against the table without a name mapping.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('data/import/a.parquet')" | grep files_registered > "${CLICKHOUSE_TMP}/first.out" &
first_pid=$!
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"

# The second command commits first, and sets the default name mapping.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('data/import/b.parquet')" | grep files_registered

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
wait $first_pid
cat "${CLICKHOUSE_TMP}/first.out"

$CH --query "SELECT x FROM ${TABLE} ORDER BY x"

$CH --query "DROP TABLE ${TABLE} SYNC"
