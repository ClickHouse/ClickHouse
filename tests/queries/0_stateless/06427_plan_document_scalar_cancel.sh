#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A cancel from the client stops a `RUN PLAN` query while the plan of a scalar runs, as it stops a query with a
# scalar subquery. The plan of the scalar reads `system.numbers`, so it does not end by itself.

query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}"
document='{"version": 1, "result": "r", "nodes": [
  {"id": "numbers", "op": "read", "table": "system.numbers", "columns": ["number"]},
  {"id": "__plan_scalar_top", "op": "aggregate", "input": "numbers", "aggregates": ["max(number) AS m"]},
  {"id": "one", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "r", "op": "project", "input": "one", "columns": ["dummy + __plan_scalar_top AS value"], "scalars": ["__plan_scalar_top"]}]}'

$CLICKHOUSE_CLIENT --query_id="$query_id" --query="RUN PLAN '${document}' SETTINGS allow_experimental_query_plan_document = 1, enable_parallel_replicas = 0, max_rows_to_read = 0, max_bytes_to_read = 0" >/dev/null 2>&1 &
client_pid=$!

scalar_started=0
for _ in {0..60}
do
    $CLICKHOUSE_CLIENT --query "SELECT count() > 0 FROM system.processes WHERE query_id = '$query_id' AND read_rows > 0" | grep -qxF '1' && { scalar_started=1; break; }
    sleep 0.5
done

kill -INT $client_pid

# The query must stop soon after the cancel. If it does not, stop it here: the client would wait for it without end.
query_stopped=0
for _ in {0..60}
do
    $CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id'" | grep -qxF '0' && { query_stopped=1; break; }
    sleep 0.5
done
if [[ $query_stopped != 1 ]]; then
    $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
fi
wait $client_pid

if [[ $scalar_started != 1 ]]; then
    echo 'The plan of the scalar did not start before the cancel' >&2
    exit 1
fi
if [[ $query_stopped != 1 ]]; then
    echo 'The cancel of the client did not stop the query'
fi

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "SELECT exception FROM system.query_log WHERE query_id = '$query_id' AND current_database = '$CLICKHOUSE_DATABASE' AND event_date >= yesterday()" | grep -owF "QUERY_WAS_CANCELLED_BY_CLIENT"
