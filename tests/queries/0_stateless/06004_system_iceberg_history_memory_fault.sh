#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# Tag no-fasttest: Iceberg needs Avro.
# Tag no-random-detach: the test runs queries with `memory_tracker_fault_probability`, and when `ATTACH` fails under
#   an injected fault the table stays detached

# A memory limit hit while `system.iceberg_history` builds its rows fails the query with MEMORY_LIMIT_EXCEEDED,
# instead of leaving the columns of a row with different sizes (LOGICAL_ERROR in `Chunk`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_hist_fault"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
rm -rf "${TABLE_PATH}"

$CLICKHOUSE_CLIENT -q "CREATE TABLE ${TABLE} (x Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
# One snapshot per INSERT.
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg=1 -q "$(for i in {1..20}; do echo "INSERT INTO ${TABLE} VALUES ($i);"; done)"

QUERY="SELECT count(), countIf(length(summary) > 0) FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}'"
$CLICKHOUSE_CLIENT -q "$QUERY"

unexpected=0
start=$SECONDS
for _ in {1..40}; do
    out=$($CLICKHOUSE_CLIENT --send_logs_level=fatal --memory_tracker_fault_probability=0.001 --max_untracked_memory=0 \
          --max_threads=1 -q "$QUERY" 2>&1)
    # The full history, the table skipped (a fault while reading its metadata), or MEMORY_LIMIT_EXCEEDED.
    # Anything else (LOGICAL_ERROR, a partial count, a dead server) is a failure.
    if [[ "$out" == *LOGICAL_ERROR* ]] || { [ "$out" != "20	20" ] && [ "$out" != "0	0" ] && [[ "$out" != *MEMORY_LIMIT_EXCEEDED* ]]; }; then
        echo "unexpected: $out"
        unexpected=1
    fi
    (( SECONDS - start < 60 )) || break
done
[ $unexpected -eq 0 ] && echo OK

# The server is alive.
$CLICKHOUSE_CLIENT -q "SELECT 1"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
