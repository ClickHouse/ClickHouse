#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-parallel: the fail point is global, and the `add_files` or insert of another test could hit it.
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows

# An `add_files` whose write of the metadata file was not confirmed may still be committed by the request later. Until
# its marker expires, `remove_orphan_files` must stay excluded: it would delete the registered files, and the manifests
# that the late commit would publish.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_add_files=1 --allow_iceberg_remove_orphan_files=1"

trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT iceberg_add_files_lose_metadata_commit_request" ||:; rm -rf "${TABLE_PATH}"' EXIT

$CH --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
mkdir -p "${TABLE_PATH}import"
$CH --query "INSERT INTO FUNCTION file('${TABLE}/import/f.parquet') SELECT toInt64(1) AS id"

$CH --query "SYSTEM ENABLE FAILPOINT iceberg_add_files_lose_metadata_commit_request"
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/f.parquet')" 2>&1 \
    | grep -q 'The outcome of the add_files commit of the Iceberg table .* is unknown' && echo "outcome unknown"

echo "add_files markers kept: $(find "${TABLE_PATH}_orphan_cleanup_leases" -name 'add_files.*' | wc -l | tr -d ' ')"
echo "manifests kept: $(( $(find "${TABLE_PATH}" -name '*.avro' | wc -l) > 0 ))"
$CH --query "ALTER TABLE ${TABLE} EXECUTE remove_orphan_files()" 2>&1 | grep -m1 -o 'a concurrent `add_files` holds'
echo "data files: $(find "${TABLE_PATH}" -name '*.parquet' | wc -l | tr -d ' ')"

# The lease of a crashed or uncertain `add_files` does not stop another `add_files`, and the file was not registered.
$CH --query "ALTER TABLE ${TABLE} EXECUTE add_files('import/f.parquet')" | grep -v bytes_registered
$CH --query "SELECT count(), sum(id) FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE} SYNC"
