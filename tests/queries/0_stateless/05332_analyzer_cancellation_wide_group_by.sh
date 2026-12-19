#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The conversion of a filter with 10000 conditions on the columns of a subquery to CNF takes
# far longer than the 1 s limit, so the query must fail during analysis, before it is planned.
# The conversion keeps the conditions in hash tables, and the hash of a column includes
# the subquery that the column is from.
# `optimize_flatten_redundant_subqueries` is disabled, because it would remove the subquery.
# The test used 10000 GROUP BY keys, and then 10000 aggregate functions with `optimize_syntax_fuse_functions` before.
# The passes over them do not hash the subquery now.
# The conditions are the columns themselves, and not comparisons: the resolution of 10000 functions
# would be most of the time of the test under the thread fuzzer.
# The filter is a conjunction of 100 disjunctions of 100 columns: (c1 OR ... OR c100) AND (c101 OR ... OR c200) AND ...
# The conversion to CNF is recursive, with the depth of the number of the arguments of `and` and of `or`,
# and a single `and` of 10000 columns is `TOO_DEEP_RECURSION` in the builds with sanitizers.

COLS=$(seq 1 10000 | sed 's/.*/c& UInt8/' | paste -sd, -)
CONDITIONS=$(seq 1 10000 | xargs -n 100 | sed 's/[0-9]\+/c&/g; s/ / OR /g; s/.*/(&)/' | paste -sd'#' - | sed 's/#/ AND /g')
QUERY_ID="${CLICKHOUSE_DATABASE}_wide_group_by_$(random_str 10)"

echo "CREATE TABLE wide ($COLS) ENGINE = Memory" | $CLICKHOUSE_CLIENT

echo "SELECT count() FROM (SELECT * FROM wide) WHERE $CONDITIONS FORMAT Null
    SETTINGS enable_analyzer = 1, optimize_flatten_redundant_subqueries = 0, convert_query_to_cnf = 1, max_execution_time = 1, timeout_overflow_mode = 'throw', log_queries = 1" \
    | $CLICKHOUSE_CLIENT --query_id "$QUERY_ID" 2>&1 | grep -o -m1 TIMEOUT_EXCEEDED

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT type, ProfileEvents['QueryPlanBuildMicroseconds'] = 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$QUERY_ID' AND type != 'QueryStart'"

$CLICKHOUSE_CLIENT -q "DROP TABLE wide"
