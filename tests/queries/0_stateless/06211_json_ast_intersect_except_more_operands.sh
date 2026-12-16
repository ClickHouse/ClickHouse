#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `SelectIntersectExceptQuery` with more than two operands in `clickhouse_json` is folded to the left,
# like `SELECT 1 EXCEPT ALL SELECT 2 EXCEPT ALL SELECT 3`, instead of reaching the plan with three inputs.

operand() { echo "{\"type\":\"SelectQuery\",\"select\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"Literal\",\"value\":{\"field_type\":\"UInt64\",\"value\":$1}}]}}"; }

query()
{
    local operator=$1
    shift
    local operands
    operands=$(for value in "$@"; do operand "$value"; done | paste -sd, -)
    echo "{\"type\":\"SelectWithUnionQuery\",\"list_of_selects\":{\"type\":\"ExpressionList\",\"children\":[{\"type\":\"SelectIntersectExceptQuery\",\"final_operator\":\"$operator\",\"children\":[$operands]}]}}"
}

$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'EXCEPT ALL' 1 2 3)"
$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'EXCEPT DISTINCT' 1 1 2)"
$CLICKHOUSE_LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json --query "$(query 'INTERSECT ALL' 4 4 4 4)"
