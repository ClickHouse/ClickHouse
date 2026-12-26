#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `_internal_prewhere_order` gives, per table, the conditions to move to PREWHERE and their order instead of the choice
# of the PREWHERE optimizer. `EXPLAIN cascades_choices = 3` exports the PREWHERE orders of a query in its bundle.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE prewhere_pin (a UInt32, b String, x UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
    INSERT INTO prewhere_pin SELECT number % 10, toString(number), number % 7 FROM numbers(10000);
"

# The export needs the Cascades optimizer; the pin works without it.
EXPORT_SETTINGS="--enable_cascades_optimizer=1 --make_distributed_plan=1 --distributed_plan_execute_locally=1
    --distributed_plan_fallback_to_local_execution=0 --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0
    --max_rows_to_group_by=0 --param__internal_cascades_cluster_node_count=3"
PREWHERE_SETTINGS="--optimize_move_to_prewhere=1 --move_all_conditions_to_prewhere=1 --allow_reorder_prewhere_conditions=1"

# The PREWHERE orders of the bundle of the query `$1`, one JSON array.
function exported_orders()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $EXPORT_SETTINGS $PREWHERE_SETTINGS --format TSVRaw "${@:2}" -q "EXPLAIN cascades_choices = 3 $1" | grep '^{' \
        | $CLICKHOUSE_LOCAL --input-format LineAsString --structure 'line String' \
            -q "SELECT arrayStringConcat(groupArray(JSONExtractRaw(line, 'prewhere_orders')), '') FROM table"
}

# The conditions of each order of `$1`, without the table name, which has the name of the test database.
function conditions()
{
    $CLICKHOUSE_LOCAL --param_orders="$1" -q "SELECT arrayMap(o -> o.2, JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))'))"
}

# The number of conditions of the first order of `$1`.
function count_conditions()
{
    $CLICKHOUSE_LOCAL --param_orders="$1" -q "SELECT length(JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))')[1].2)"
}

# The orders of `$1` with the conditions of each order reversed.
function reversed()
{
    $CLICKHOUSE_LOCAL --param_orders="$1" -q "
        SELECT toJSONString(arrayMap(o -> CAST((o.1, arrayReverse(o.2)), 'Tuple(table String, prewhere Array(String))'),
            JSONExtract({orders:String}, 'Array(Tuple(table String, prewhere Array(String)))')))" --format TSVRaw
}

# The order that the optimizer chooses and the names of the conditions depend on the settings, so the test prints neither.
QUERY="SELECT count() FROM prewhere_pin WHERE b LIKE '%7%' AND a = 3"
ORDERS=$(exported_orders "$QUERY")
echo "exported conditions: $(count_conditions "$ORDERS")"
PINNED=$(reversed "$ORDERS")
[ "$(conditions "$(exported_orders "$QUERY" --param__internal_prewhere_order="$PINNED")")" == "$(conditions "$PINNED")" ] \
    && echo "the export with the reversed order pinned has the reversed order" || echo "the pin is not applied"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $PREWHERE_SETTINGS --param__internal_prewhere_order="$PINNED" --log_comment="06321_$CLICKHOUSE_DATABASE" -q "$QUERY"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT max(ProfileEvents['PrewhereOrderPinsApplied']) > 0, max(ProfileEvents['PrewhereOrderPinsNotApplied']) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '06321_$CLICKHOUSE_DATABASE' AND type = 'QueryFinish'"

echo "an order that names no condition of the read:"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $PREWHERE_SETTINGS --send_logs_level=error --log_comment="06321_none_$CLICKHOUSE_DATABASE" -q "$QUERY" \
    --param__internal_prewhere_order="[{\"table\": \"$CLICKHOUSE_DATABASE.prewhere_pin\", \"prewhere\": [\"no_such_condition\"]}]"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT max(ProfileEvents['PrewhereOrderPinsApplied']) > 0, max(ProfileEvents['PrewhereOrderPinsNotApplied']) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '06321_none_$CLICKHOUSE_DATABASE' AND type = 'QueryFinish'"

# The planning refuses the order, so the query does not run (it would throw on the rows with `x = 0`).
echo "a condition that can throw, before the conditions in front of it in the query:"
GUARDED="SELECT count() FROM prewhere_pin WHERE b != '' AND toUInt32OrZero(b) % 1000 > 0 AND intDiv(1000, x) > 300"
GUARDED_ORDERS=$(exported_orders "$GUARDED")
echo "exported conditions: $(count_conditions "$GUARDED_ORDERS")"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $PREWHERE_SETTINGS --param__internal_prewhere_order="$(reversed "$GUARDED_ORDERS")" -q "$GUARDED" 2>&1 \
    | grep -o -m1 "Code: 36"

$CLICKHOUSE_CLIENT -q "DROP TABLE prewhere_pin;"
