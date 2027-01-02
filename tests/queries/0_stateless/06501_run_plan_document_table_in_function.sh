#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A plan document reads tables only in `read` nodes. So an expression cannot call a user-defined function that has a
# subquery, also when it calls it through another function. Functions are global for the server, so their names have the
# name of the test database.

plus_one="plus_one_06501_${CLICKHOUSE_DATABASE}"
largest="largest_06501_${CLICKHOUSE_DATABASE}"
plus_largest="plus_largest_06501_${CLICKHOUSE_DATABASE}"
has_rows="has_rows_06501_${CLICKHOUSE_DATABASE}"

function drop_functions()
{
    for name in "$plus_one" "$plus_largest" "$largest" "$has_rows"; do
        ${CLICKHOUSE_CLIENT} -q "DROP FUNCTION IF EXISTS ${name}"
    done
}

drop_functions
${CLICKHOUSE_CLIENT} -q "
CREATE FUNCTION ${plus_one} AS (v) -> v + 1;
CREATE FUNCTION ${largest} AS () -> (SELECT max(dummy) FROM system.one);
CREATE FUNCTION ${plus_largest} AS (v) -> v + ${largest}();
CREATE FUNCTION ${has_rows} AS () -> EXISTS(SELECT 1 FROM system.one);
"

function run_plan()
{
    ${CLICKHOUSE_CLIENT} --allow_experimental_query_plan_document 1 --enable_parallel_replicas 0 --automatic_parallel_replicas_mode 0 \
        --send_logs_level none -q "RUN PLAN '$1'" 2>&1 | grep -o '^Code: [0-9]*\.\|^[0-9]*$'
}

# $1 is the expression of a `project` node, $2 is the filter of the `read` node.
function document()
{
    echo "{\"version\": 1, \"result\": \"p\", \"nodes\": [
        {\"id\": \"r\", \"op\": \"read\", \"table\": \"system.one\", \"columns\": [\"dummy\"], \"filter\": \"$2\"},
        {\"id\": \"p\", \"op\": \"project\", \"input\": \"r\", \"columns\": [\"$1 AS y\"]}]}"
}

echo "-- a function without a subquery"
run_plan "$(document "${plus_one}(dummy)" "${plus_one}(dummy) = 1")"
echo "-- a function with a subquery: in a column, through another function, in the filter of a read"
run_plan "$(document "${largest}()" "dummy = 0")"
run_plan "$(document "${plus_largest}(dummy)" "dummy = 0")"
run_plan "$(document "dummy" "${has_rows}()")"

drop_functions
