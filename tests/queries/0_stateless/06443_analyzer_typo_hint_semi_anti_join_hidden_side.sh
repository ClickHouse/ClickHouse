#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `semi_join_include_columns_from_both_sides = 0` and `anti_join_include_columns_from_both_sides = 0` hide the columns of
# one side of the join. The hint of `UNKNOWN_IDENTIFIER` must name only columns that can be referenced at that place.

S0="SETTINGS semi_join_include_columns_from_both_sides = 0"
A0="SETTINGS anti_join_include_columns_from_both_sides = 0"

# Prints the unknown identifier and its hint. `serverError` annotations of a `.sql` test check only the error code.
hint()
{
    echo "$1"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$2" 2>&1 \
        | grep -m1 -oE 'Unknown [a-z ]*identifier `[^`]*`(\. Maybe you meant: \[[^]]*\])?' || echo "no UNKNOWN_IDENTIFIER"
}

echo "-- Hidden side"
hint "LEFT SEMI" "SELECT right_col FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON true $S0"
hint "RIGHT SEMI" "SELECT left_cox FROM (SELECT 1 AS left_col) AS t1 RIGHT SEMI JOIN (SELECT 2 AS id) AS t2 ON true $S0"
hint "LEFT ANTI" "SELECT right_cox FROM (SELECT 1 AS id) AS t1 LEFT ANTI JOIN (SELECT 2 AS right_col) AS t2 ON true $A0"
hint "RIGHT ANTI" "SELECT left_col FROM (SELECT 1 AS left_col) AS t1 RIGHT ANTI JOIN (SELECT 2 AS id) AS t2 ON true $A0"
hint "similar column of the visible side" "SELECT val_b FROM (SELECT 1 AS val_a) AS t1 LEFT SEMI JOIN (SELECT 2 AS val_b) AS t2 ON true $S0"
hint "table alias" "SELECT hidden_tb_.right_col FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS hidden_tbl ON true $S0"
hint "subcolumn" "SELECT tup.val_x FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT CAST(tuple(2), 'Tuple(val_1 UInt8)') AS tup) AS t2 ON true $S0"
hint "USING" "SELECT right_col FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 1 AS id, 2 AS right_col) AS t2 USING (id) $S0"
hint "ON of an outer join" "SELECT id FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON true LEFT JOIN (SELECT 3 AS c) AS t3 ON t1.id = right_col $S0"
hint "correlated subquery" "SELECT id FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON true WHERE EXISTS (SELECT right_col FROM (SELECT 3 AS c) AS t3) $S0"

echo "-- Visible side"
hint "default settings" "SELECT right_cox FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON true"
hint "ON of the same join" "SELECT id FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON t1.id = right_cox $S0"
hint "lambda in ON of the same join" "SELECT id FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON arrayExists(x -> right_cox = x, [1]) $S0"
hint "subquery in ON of the same join" "SELECT id FROM (SELECT 1 AS id) AS t1 LEFT SEMI JOIN (SELECT 2 AS right_col) AS t2 ON t1.id = (SELECT right_cox) $S0"
hint "ON of an inner join on the hidden side" "SELECT c FROM (SELECT 1 AS id) AS t1 INNER JOIN (SELECT 2 AS right_col) AS t2 ON t1.id = right_cox RIGHT SEMI JOIN (SELECT 3 AS c) AS t3 ON true $S0"
hint "ARRAY JOIN on the hidden side" "SELECT id FROM (SELECT [1] AS arr_col) AS t1 ARRAY JOIN arr_cox AS el RIGHT SEMI JOIN (SELECT 3 AS id) AS t2 ON true $S0"
