#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas, no-ordinary-database, no-replicated-database
# Regression: a row policy passes a SQL UDF by name, `arrayExists(f, [id])`, and the analyzer inlines
# its body into the filter. If `DROP FUNCTION f` runs after the filter was analyzed but before the
# dependencies of the plan are collected, the raw AST walk can no longer tell the identifier `f`
# from a column, so it would not notice the UDF; the plan, with the old body baked in, must still
# not be stored. The analyzer marks the plan ineligible when it inlines the UDF, so the query does
# not reach the failpoint at all. Without that, it pauses there, the function is dropped, and a
# repeated query would hit the stored plan and keep enforcing the old body instead of failing.
# See 04655 for the rationale of the failpoint and the tags. The failpoint is server-wide, and the
# test creates a global user and a global function, which is why the test is `no-parallel`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06145_${CLICKHOUSE_DATABASE}"
SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1"
QUERY="SELECT 'rows:', count() FROM ${CLICKHOUSE_DATABASE}.t_06145"

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_plan_cache_pause_after_logical_plan" 2>/dev/null' EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_06145;
    CREATE TABLE t_06145 (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t_06145 VALUES (1), (2), (3);
    CREATE OR REPLACE FUNCTION f_06145 AS x -> x <= 2;

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    REVOKE ALL ON *.* FROM $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06145 TO $user;
    CREATE ROW POLICY p_06145 ON ${CLICKHOUSE_DATABASE}.t_06145 USING arrayExists(f_06145, [id]) TO $user;
    SYSTEM DROP QUERY PLAN CACHE;
"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT query_plan_cache_pause_after_logical_plan"

# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT --user="$user" $SETTINGS --query "$QUERY" > "${CLICKHOUSE_TMP}/06145_result.txt" 2>&1 &
select_pid=$!

timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT query_plan_cache_pause_after_logical_plan PAUSE" > /dev/null 2>&1 &
waiter_pid=$!

# Whichever finishes first: the query (the plan was not eligible for the cache) or the waiter (the
# query is paused before its dependencies are collected).
wait -n $select_pid $waiter_pid
if kill -0 $select_pid 2>/dev/null
then
    echo "the query reached the failpoint query_plan_cache_pause_after_logical_plan"
    $CLICKHOUSE_CLIENT --query "DROP FUNCTION f_06145"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_plan_cache_pause_after_logical_plan"
fi
wait $select_pid
kill $waiter_pid 2>/dev/null
wait $waiter_pid 2>/dev/null
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_plan_cache_pause_after_logical_plan"

cat "${CLICKHOUSE_TMP}/06145_result.txt"
rm -f "${CLICKHOUSE_TMP}/06145_result.txt"

$CLICKHOUSE_CLIENT --query "DROP FUNCTION IF EXISTS f_06145"

# Fresh analysis can no longer resolve the policy. A stored plan would keep returning 2 rows.
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT --user="$user" $SETTINGS --query "$QUERY" 2>&1 | grep -q 'UNKNOWN_IDENTIFIER' && echo 'UNKNOWN_IDENTIFIER'

$CLICKHOUSE_CLIENT --query "
    DROP ROW POLICY p_06145 ON ${CLICKHOUSE_DATABASE}.t_06145;
    DROP USER $user;
    DROP TABLE t_06145;
"
