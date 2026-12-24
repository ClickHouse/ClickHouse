#!/usr/bin/env bash

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The definer of a dictionary cannot be dropped while the dictionary is in a database whose tables have UUIDs:
# the dependency is tracked by the UUID. A dictionary that moves there from an `Ordinary` database gets a UUID,
# and its definer starts to be tracked. A dictionary that moves back loses the UUID; it keeps working, and
# its definer can be dropped after the dictionary is dropped.

atomic="${CLICKHOUSE_DATABASE}_atomic"
ordinary="${CLICKHOUSE_DATABASE}_ordinary"
definer="definer_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DATABASE IF EXISTS ${atomic} SYNC;
        DROP DATABASE IF EXISTS ${ordinary} SYNC;
        DROP USER IF EXISTS ${definer};
    "
}

trap cleanup EXIT
cleanup

# Prints the error code the query failed with, or `ok`.
run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --query "$1" 2>&1)
    if [ -z "${output}" ]
    then
        echo "ok"
    else
        grep -o -m1 -E '\([A-Z_]+\)' <<< "${output}" | tr -d '()'
    fi
}

${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${atomic} ENGINE = Atomic"
${CLICKHOUSE_CLIENT} --allow_deprecated_database_ordinary 1 --query "CREATE DATABASE ${ordinary} ENGINE = Ordinary"
${CLICKHOUSE_CLIENT} --query "
    CREATE USER ${definer};
    CREATE DICTIONARY ${ordinary}.d (k UInt64, who String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, currentUser() AS who')) LAYOUT(DIRECT())
        DEFINER = ${definer} SQL SECURITY DEFINER;
"

echo "moved to the Atomic database"
run "RENAME DICTIONARY ${ordinary}.d TO ${atomic}.d"
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${atomic}.d', 'who', toUInt64(1)) = '${definer}'"
run "DROP USER ${definer}"

echo "moved back to the Ordinary database"
run "RENAME DICTIONARY ${atomic}.d TO ${ordinary}.d"
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${ordinary}.d', 'who', toUInt64(1)) = '${definer}'"
run "DROP DICTIONARY ${ordinary}.d SYNC"
run "DROP USER ${definer}"
