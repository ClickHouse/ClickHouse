#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# no-fasttest: needs the XGBoost contrib, which is not built in the fast test.
# no-random-detach: the dictionary is reattached while its training runs in the background, which stops the training
#   the test waits for

# A forced reload stops the training it replaces, and dropping an XGBoost dictionary stops its training, also after the
# queries that started the loadings have returned.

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

# A loading runs in the thread group of the query that started it, so `system.stack_trace` shows its thread with that query id.
function training_threads()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.stack_trace WHERE thread_name = 'ExternalLoader' AND query_id = '$1'"
}

function wait_started()
{
    for _ in {1..600}; do
        [ "$(training_threads "$1")" -gt 0 ] && { echo 1; return; }
        sleep 0.1
    done
    echo 0
}

# A capture can miss a thread, so a training counts as stopped after three empty captures in a row.
function wait_stopped()
{
    local empty=0
    for _ in {1..600}; do
        if [ "$(training_threads "$1")" = 0 ]; then
            empty=$((empty + 1))
            [ "$empty" -ge 3 ] && { echo 1; return; }
        else
            empty=0
        fi
        sleep 0.1
    done
    echo 0
}

first="${CLICKHOUSE_DATABASE}_reload_1"
second="${CLICKHOUSE_DATABASE}_reload_2"

$CLICKHOUSE_CLIENT --query_id "$first" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY model" >/dev/null 2>&1 &
wait_started "$first"

# The second reload replaces the running loading: the first training stops and the second one keeps running.
$CLICKHOUSE_CLIENT --query_id "$second" --max_execution_time 0 -q "SYSTEM RELOAD DICTIONARY model" >/dev/null 2>&1 &
wait_stopped "$first"
wait_started "$second"

$CLICKHOUSE_CLIENT -q "DROP DICTIONARY model"
wait
wait_stopped "$second"

$CLICKHOUSE_CLIENT -q "DROP TABLE training"
