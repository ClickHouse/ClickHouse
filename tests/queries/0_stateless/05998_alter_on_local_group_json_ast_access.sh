#!/usr/bin/env bash
# `ON LOCAL GROUP` changes the required access of the settings commands on a view.
# A JSON AST can carry the flag on any command, which must keep its own access.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_05998_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM src;
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT ALTER VIEW MODIFY REFRESH ON ${CLICKHOUSE_DATABASE}.mv TO ${user};
"

query=$($CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(
        parseQueryToJSON('ALTER TABLE ${CLICKHOUSE_DATABASE}.mv MODIFY COMMENT \'changed\''),
        '\"on_local_group\":false', '\"on_local_group\":true')")
grep -c '"on_local_group":true' <<< "${query}"

$CLICKHOUSE_CLIENT --user "${user}" --enable_json_ast_dialect=1 --dialect=clickhouse_json --query="${query}" 2>&1 \
    | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "SELECT comment = '' FROM system.tables WHERE database = currentDatabase() AND name = 'mv'"

$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
