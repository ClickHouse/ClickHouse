#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
db2="${CLICKHOUSE_DATABASE_2}"
arms="none select_all show_table show_db show_all"

$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db2}"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db2}"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.t_policy (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db2}.t_plain (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p ON ${db}.*"
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY p ON ${db}.* USING length(file(toString(x), '')) >= 0 TO ALL"

# The users differ only in where they may show row policies. `READ ON FILE` lets the hidden filter
# run, so a query the tool lets through really calls `file`.
for arm in $arms; do
    user="u_${arm}_${CLICKHOUSE_DATABASE}"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "CREATE USER ${user}"
    $CLICKHOUSE_CLIENT -q "GRANT READ ON FILE TO ${user}"
    if [ "$arm" = "select_all" ]; then
        $CLICKHOUSE_CLIENT -q "GRANT SELECT ON *.* TO ${user}"
    else
        $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.t_policy, SELECT ON ${db2}.t_plain TO ${user}"
    fi
    case "$arm" in
        show_table) $CLICKHOUSE_CLIENT -q "GRANT SHOW ROW POLICIES ON ${db}.t_policy, SHOW ROW POLICIES ON ${db2}.t_plain TO ${user}" ;;
        show_db) $CLICKHOUSE_CLIENT -q "GRANT SHOW ROW POLICIES ON ${db}.*, SHOW ROW POLICIES ON ${db2}.* TO ${user}" ;;
        show_all) $CLICKHOUSE_CLIENT -q "GRANT SHOW ROW POLICIES ON *.* TO ${user}" ;;
    esac
done

CLICKHOUSE_AI_TEST_ARMS="${arms}" python3 "$CUR_DIR"/06191_client_ai_readonly_tool_row_policy_show_scope.python

for arm in $arms; do
    $CLICKHOUSE_CLIENT -q "DROP USER u_${arm}_${CLICKHOUSE_DATABASE}"
done
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY p ON ${db}.*"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db2}"
