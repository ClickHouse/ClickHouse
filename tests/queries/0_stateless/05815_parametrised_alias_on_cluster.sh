#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: uses ON CLUSTER
# ON CLUSTER replaces `currentDatabase()` with a literal before queueing the query, keeping its alias:
# the alias parameter of a handler, and the alias of a view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
H="h_alias_cluster_${CLICKHOUSE_DATABASE}"
P="/h_alias_cluster_${CLICKHOUSE_DATABASE}"

trap '$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$H\`"' EXIT
$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$H\`"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "CREATE HANDLER \`$H\` ON CLUSTER test_shard_localhost URL '$P' AS SELECT currentDatabase() AS {a:Identifier} FORMAT TSVWithNames"
$CLICKHOUSE_CLIENT -q "SELECT position(query, 'AS {a:Identifier}') > 0 FROM system.handlers WHERE name = '$H'"
${CLICKHOUSE_CURL} -sS "${BASE}${P}?a=x" | sed "s/^${CLICKHOUSE_DATABASE}\$/DB/"

$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none --param_a=x -q "CREATE VIEW v_alias_cluster ON CLUSTER test_shard_localhost AS SELECT currentDatabase() AS {a:Identifier}, currentDatabase() AS b"
$CLICKHOUSE_CLIENT -q "SELECT x = currentDatabase(), b = currentDatabase() FROM v_alias_cluster"
$CLICKHOUSE_CLIENT -q "DROP VIEW v_alias_cluster"
