#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-parallel: the fail point is global, and the `remove_orphan_files` of another test could hit it.
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# A deletion of `remove_orphan_files` whose request was not confirmed may still reach the storage later. Until its
# marker expires, `add_files` must stay excluded: it would register a file that the late deletion then removes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
# The failed deletion and the kept marker are logged as warnings, which are expected here.
CH="${CLICKHOUSE_CLIENT} --send_logs_level=error --session_timezone=UTC --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1 --allow_iceberg_remove_orphan_files=1 --iceberg_orphan_files_min_retention_seconds=0"

trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT iceberg_remove_orphan_files_lose_delete_request" ||:; rm -rf "${TABLE_PATH}"' EXIT

$CH --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}import"
$CH --query "INSERT INTO FUNCTION file('${TABLE}/import/f.parquet') SELECT toInt64(1) AS id"
# Older than the cutoff of the cleanup below, so that it is an orphan to delete.
touch -d '2020-01-01 00:00:00' "${TABLE_PATH}import/f.parquet"

$CH --query "SYSTEM ENABLE FAILPOINT iceberg_remove_orphan_files_lose_delete_request"
# The cutoff is taken from the clock of the server, which sees the file times shifted with its clock in the
# `clock offset` jobs: a fixed date could be earlier than the file. A day back, so that it is not in the future in
# any time zone that the cutoff is parsed in.
OLDER_THAN=$($CH --query "SELECT toString(now() - INTERVAL 1 DAY)")
# Prints only non-zero metrics: the one deletion failed.
$CH --query "ALTER TABLE ${TABLE} EXECUTE remove_orphan_files(older_than = '${OLDER_THAN}')" | grep -v $'\t0$'

echo "cleanup markers kept: $(find "${TABLE_PATH}_orphan_cleanup_leases" -name 'cleanup.*' | wc -l | tr -d ' ')"
echo "data files: $(find "${TABLE_PATH}" -name '*.parquet' | wc -l | tr -d ' ')"
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/f.parquet')" 2>&1 | grep -m1 -o 'a concurrent `remove_orphan_files` holds'
$CH --query "SELECT count() FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE} SYNC"
