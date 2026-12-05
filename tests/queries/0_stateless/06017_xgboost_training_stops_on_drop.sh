#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the XGBoost contrib, which is not built in the fast test.

# Dropping an XGBoost dictionary stops its training, also after the query that started the loading has returned.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_xgboost 1 -q "
    CREATE TABLE training (x1 Float64, x2 Float64, y Float64) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO training SELECT number, number * 2, 2 * number + 3 * (number * 2) FROM numbers(100000);
    CREATE DICTIONARY model (x1 Float64, x2 Float64, y Float64) PRIMARY KEY (x1, x2)
    SOURCE(CLICKHOUSE(TABLE 'training')) LAYOUT(XGBOOST(num_iterations 1000000 nthread 1)) LIFETIME(0)
    SETTINGS(dictionary_lazy_load = 1);
"

# The loading runs in the thread group of this query, so `system.stack_trace` shows its thread with this query id.
query_id="${CLICKHOUSE_DATABASE}_reload"
$CLICKHOUSE_CLIENT --query_id "$query_id" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY model" >/dev/null 2>&1 &
training_threads="SELECT count() FROM system.stack_trace WHERE thread_name = 'ExternalLoader' AND query_id = '$query_id'"

started=0
for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "$training_threads")" -gt 0 ] && { started=1; break; }
    sleep 0.1
done
echo "$started"

$CLICKHOUSE_CLIENT -q "DROP DICTIONARY model"
wait

# A capture can miss a thread, so the training counts as stopped after three empty captures in a row.
empty=0
for _ in {1..600}; do
    if [ "$($CLICKHOUSE_CLIENT -q "$training_threads")" = 0 ]; then
        empty=$((empty + 1))
        [ "$empty" -ge 3 ] && break
    else
        empty=0
    fi
    sleep 0.1
done
[ "$empty" -ge 3 ] && echo 1 || echo 0

$CLICKHOUSE_CLIENT -q "DROP TABLE training"
