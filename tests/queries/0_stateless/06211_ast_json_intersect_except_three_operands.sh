#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `SelectIntersectExceptQuery` in `clickhouse_json` is binary. With three operands it reached the plan
# and failed with LOGICAL_ERROR, now it is rejected with BAD_ARGUMENTS.

operand()
{
    echo "{\"type\":\"SelectQuery\",\"select\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"Literal\",\"value\":{\"field_type\":\"UInt64\",\"value\":$1}}]}}"
}

query()
{
    local operator=$1
    shift
    local operands
    operands=$(for value in "$@"; do operand "$value"; done | paste -sd, -)
    echo "{\"type\":\"SelectWithUnionQuery\",\"list_of_selects\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"SelectIntersectExceptQuery\",\"final_operator\":\"$operator\",\"children\":[$operands]}]}}"
}

$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'EXCEPT ALL' 1 2)"
$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'EXCEPT ALL' 1 2 3)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS\|LOGICAL_ERROR'
$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'INTERSECT DISTINCT' 4 4 4)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS\|LOGICAL_ERROR'
