#!/usr/bin/env bash
# A SQL-defined HTTP handler binds the query parameter of an `AS {name:Identifier}` alias,
# also on a SQL user-defined function that it expands. Both are global objects, named per database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
H="h_alias_${CLICKHOUSE_DATABASE}"
P="/h_alias_${CLICKHOUSE_DATABASE}"
HF="h_alias_udf_${CLICKHOUSE_DATABASE}"
PF="/h_alias_udf_${CLICKHOUSE_DATABASE}"
F="f_alias_${CLICKHOUSE_DATABASE}"

trap '$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$H\`; DROP HANDLER IF EXISTS \`$HF\`; DROP FUNCTION IF EXISTS \`$F\`"' EXIT
$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$H\`; CREATE HANDLER \`$H\` URL '$P' AS SELECT number AS {a:Identifier} FROM numbers(2) FORMAT TSVWithNames"
$CLICKHOUSE_CLIENT -q "SELECT position(query, '{a:Identifier}') > 0 FROM system.handlers WHERE name = '$H'"
${CLICKHOUSE_CURL} -sS "${BASE}${P}?a=x"
${CLICKHOUSE_CURL} -sS "${BASE}${P}?param_a=y"

$CLICKHOUSE_CLIENT -q "DROP FUNCTION IF EXISTS \`$F\`; CREATE FUNCTION \`$F\` AS () -> 1"
$CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$HF\`; CREATE HANDLER \`$HF\` URL '$PF' AS SELECT \`$F\`() AS {a:Identifier} FORMAT TSVWithNames"
$CLICKHOUSE_CLIENT -q "SELECT position(query, '1 AS {a:Identifier}') > 0 FROM system.handlers WHERE name = '$HF'"
${CLICKHOUSE_CURL} -sS "${BASE}${PF}?a=z"
