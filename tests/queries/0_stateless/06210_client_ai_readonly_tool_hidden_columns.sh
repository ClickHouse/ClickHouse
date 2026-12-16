#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
variants="col tbl showcol dbsel"

$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.t_alias (x UInt32, z UInt8 ALIAS length(file(toString(x), '')) >= 0) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS q ON ${db}.t_alias"
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY q ON ${db}.t_alias USING z TO ALL"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.t_chain (x UInt32, z UInt8 ALIAS length(file(toString(x), '')) >= 0, y UInt8 ALIAS z) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.t_safe (x UInt32, y UInt32 ALIAS x + 1) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(3)"

# The users differ only in the columns they may show. `READ ON FILE` lets a hidden expression run,
# so a query the tool lets through really calls `file`. `TABLE ENGINE ON Memory` is needed for the
# temporary tables when `table_engines_require_grant` is on, as in the test configuration.
for variant in $variants; do
    user="u_${variant}_${CLICKHOUSE_DATABASE}"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "CREATE USER ${user}"
    $CLICKHOUSE_CLIENT -q "GRANT READ ON FILE, CREATE TEMPORARY TABLE ON *.*, TABLE ENGINE ON Memory, SHOW ROW POLICIES ON *.* TO ${user}"
    case "$variant" in
        col) $CLICKHOUSE_CLIENT -q "GRANT SELECT(x) ON ${db}.t_alias, SELECT(x, y) ON ${db}.t_chain, SELECT(x) ON ${db}.t_safe TO ${user}" ;;
        tbl) $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.t_alias, SELECT ON ${db}.t_chain, SELECT ON ${db}.t_safe TO ${user}" ;;
        showcol) $CLICKHOUSE_CLIENT -q "GRANT SELECT(x) ON ${db}.t_alias, SELECT(x, y) ON ${db}.t_chain, SELECT(x) ON ${db}.t_safe, SHOW COLUMNS ON ${db}.t_alias, SHOW COLUMNS ON ${db}.t_chain, SHOW COLUMNS ON ${db}.t_safe TO ${user}" ;;
        dbsel) $CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.* TO ${user}" ;;
    esac
done

CLICKHOUSE_AI_TEST_VARIANTS="${variants}" python3 "$CUR_DIR"/06210_client_ai_readonly_tool_hidden_columns.python

for variant in $variants; do
    $CLICKHOUSE_CLIENT -q "DROP USER u_${variant}_${CLICKHOUSE_DATABASE}"
done
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY q ON ${db}.t_alias"
