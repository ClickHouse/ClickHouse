#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the failpoint is global, so another test running handler DDL at the same time could hit it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `CREATE`, `ALTER` or `DROP HANDLER` that fails before its write (here: while building the new snapshot of the
# handlers, as an allocation failure would) must leave the served handlers and the stored definitions as they were.

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
P="/h_${CLICKHOUSE_DATABASE}"
H="h_${CLICKHOUSE_DATABASE}"
H2="h2_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT sql_defined_handlers_snapshot_fail; DROP HANDLER IF EXISTS \`$H\`; DROP HANDLER IF EXISTS \`$H2\`"
}
cleanup
trap cleanup EXIT

# Prints the status of a request to the URL, and the response if it succeeded.
get()
{
    local response
    response=$(${CLICKHOUSE_CURL} -sS -w '\n%{http_code}' "${BASE}${P}/$1")
    local code="${response##*$'\n'}"
    local body="${response%$'\n'*}"
    if [ "$code" = "200" ]; then
        echo "$1: $code ${body%$'\n'}"
    else
        echo "$1: $code"
    fi
}

state()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT name, query FROM system.handlers WHERE name IN ('$H', '$H2') ORDER BY name FORMAT TSV" | sed "s/${CLICKHOUSE_DATABASE}/DB/g"
    get a
    get b
}

fail()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT sql_defined_handlers_snapshot_fail; $1" 2>&1 | grep -o -m1 'FAULT_INJECTED'
}

${CLICKHOUSE_CLIENT} -q "CREATE HANDLER \`$H\` URL '${P}/a' AS SELECT 1 FORMAT TSV"
echo "-- initial"
state

fail "ALTER HANDLER \`$H\` AS SELECT 2 FORMAT TSV"
echo "-- failed alter"
state

fail "DROP HANDLER \`$H\`"
echo "-- failed drop"
state

fail "CREATE HANDLER \`$H2\` URL '${P}/b' AS SELECT 3 FORMAT TSV"
echo "-- failed create"
state

# The failed `CREATE` stored nothing, so the same handler can be created now. This also publishes a new snapshot from
# the loaded handlers, which shows whether the failed `ALTER` and `DROP` restored the first handler there.
${CLICKHOUSE_CLIENT} -q "CREATE HANDLER \`$H2\` URL '${P}/b' AS SELECT 3 FORMAT TSV"
echo "-- created"
state

${CLICKHOUSE_CLIENT} -q "ALTER HANDLER \`$H\` AS SELECT 2 FORMAT TSV"
echo "-- altered"
state

${CLICKHOUSE_CLIENT} -q "DROP HANDLER \`$H\`"
echo "-- dropped"
state
