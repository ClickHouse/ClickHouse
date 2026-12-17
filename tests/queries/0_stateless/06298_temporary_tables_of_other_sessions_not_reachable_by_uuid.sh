#!/usr/bin/env bash
# Tags: no-debug
# Tag no-debug: a reference to a table with a `UUID` clause is formatted without the clause,
# so the debug build throws a logical error for any table before the query runs ("Inconsistent AST formatting").

# A reference to a table with a `UUID` clause does not find a temporary table of another session.
# A table with a UUID is looked up by the UUID alone, and the UUID of a temporary table is not a secret:
# it is in the internal name of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

owner_url="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}&session_timeout=600"

# Runs a query in the session that owns the temporary table.
function owner()
{
    ${CLICKHOUSE_CURL} -sS "$owner_url" --data-binary "$1"
}

# Runs a query in another session. Prints the result, or the name of the error.
function other()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1" \
        | sed -E 's/^Code: [0-9]+\..*\(([A-Z_]+)\) \(version [^)]*\)$/\1/'
}

owner "CREATE TEMPORARY TABLE secret (card_number String, cvv UInt16) ENGINE = Memory"

uuid=$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND database = '' AND name = 'secret'")
internal_name="\`_temporary_and_external_tables\`.\`_tmp_${uuid}\`"

other "DESCRIBE TABLE ${internal_name} UUID '${uuid}'"
other "SELECT * FROM ${internal_name} UUID '${uuid}'"
other "SELECT * FROM system.one AS a CROSS JOIN ${internal_name} UUID '${uuid}' AS b"
other "SELECT 1 WHERE '4111' IN (SELECT card_number FROM ${internal_name} UUID '${uuid}')"
other "DESCRIBE (SELECT * FROM ${internal_name} UUID '${uuid}')"

# The owner names the table without a database.
owner "DESCRIBE TABLE secret FORMAT TSV" | cut -f 1,2

owner "DROP TEMPORARY TABLE secret"
