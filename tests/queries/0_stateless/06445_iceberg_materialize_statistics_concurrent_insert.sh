#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# - no-parallel: the fail point is global and pauses every read from object storage
# - no-replicated-database: MATERIALIZE STATISTICS runs on every replica on the same table path

# An `INSERT` that commits during the scan of `MATERIALIZE STATISTICS` leaves the current snapshot without statistics. The
# command warns about it, and the next run covers that snapshot.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
FAILPOINT="object_storage_source_pause_before_virtual_columns"
MATERIALIZE="ALTER TABLE ${TABLE} MATERIALIZE STATISTICS ALL"

trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${FAILPOINT}" ||:; rm -rf "${TABLE_PATH}"' EXIT

ndv_of_current_snapshot()
{
    python3 -c "
import json, sys
m = json.load(open(sys.argv[1]))
print([b['properties']['ndv'] for e in m.get('statistics', []) if e['snapshot-id'] == m['current-snapshot-id'] for b in e['blob-metadata']])
" "$(find "${TABLE_PATH}metadata/" -name '*.metadata.json' | sort -V | tail -n 1)"
}

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} SELECT number FROM numbers(10)"

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${FAILPOINT}"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "${MATERIALIZE}" > "${CLICKHOUSE_TMP}/${TABLE}.log" 2>&1 &
materialize_pid=$!
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT ${FAILPOINT} PAUSE"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} SELECT number + 10 FROM numbers(10)"
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${FAILPOINT}"

wait "${materialize_pid}" && echo "the first run succeeds"
grep -o "Run the command again to cover it" "${CLICKHOUSE_TMP}/${TABLE}.log"
rm -f "${CLICKHOUSE_TMP}/${TABLE}.log"
ndv_of_current_snapshot

echo "the second run, without a warning"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "${MATERIALIZE}" 2>&1
ndv_of_current_snapshot

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE} SYNC"
