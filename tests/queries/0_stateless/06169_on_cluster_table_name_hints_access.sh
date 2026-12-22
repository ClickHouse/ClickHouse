#!/usr/bin/env bash
# The host of an `ON CLUSTER` query runs it without the initiator's user, so its error for a missing table or
# database must not name a table or a database that the initiator cannot see.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLUSTER="test_shard_localhost"
TENANT="${CLICKHOUSE_DATABASE}_tenant"
VAULT="${CLICKHOUSE_DATABASE}_vault"
# One edit from the hidden database and many more from any other one, so the hint is deterministic (see 04867).
VAULT_TYPO="${CLICKHOUSE_DATABASE}_vaulq"
TABLE="ledger_${CLICKHOUSE_DATABASE}"
USER_NAME="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP DATABASE IF EXISTS ${TENANT} SYNC;
        DROP DATABASE IF EXISTS ${VAULT} SYNC;
        DROP USER IF EXISTS ${USER_NAME};
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE ${TENANT} ENGINE = Atomic;
    CREATE DATABASE ${VAULT} ENGINE = Atomic;
    CREATE TABLE ${VAULT}.${TABLE} (x UInt8) ENGINE = Memory;
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
    GRANT CLUSTER ON *.* TO ${USER_NAME};
    GRANT DROP TABLE ON ${TENANT}.* TO ${USER_NAME};
    GRANT DROP TABLE ON ${VAULT_TYPO}.* TO ${USER_NAME};
"

# The error code the host answered with (so that the statement is known to have been executed there), and whether the
# answer names the hidden database.
function on_cluster()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${USER_NAME}" --distributed_ddl_output_mode throw --query "$1 ON CLUSTER ${CLUSTER}" 2>&1)
    grep -F "There was an error on" <<< "$out" | grep -m1 -o -E "\((UNKNOWN_TABLE|UNKNOWN_DATABASE)\)" | head -1
    grep -q -F "${VAULT}" <<< "$out" && echo "names the hidden database" || echo "does not name the hidden database"
    grep -q -F "Maybe you meant" <<< "$out" && echo "suggests a name" || echo "suggests no name"
}

function local_query()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} "${@:2}" --query "$1" 2>&1)
    grep -m1 -o -E "\((UNKNOWN_TABLE|UNKNOWN_DATABASE)\)" <<< "$out" | head -1
    grep -q -F "${VAULT}" <<< "$out" && echo "names the hidden database" || echo "does not name the hidden database"
}

echo "-- ON CLUSTER, a missing table"
on_cluster "DROP TABLE ${TENANT}.${TABLE}"
echo "-- ON CLUSTER, a missing database"
on_cluster "DROP TABLE ${VAULT_TYPO}.${TABLE}"
echo "-- the same statements without ON CLUSTER, by the same user"
local_query "DROP TABLE ${TENANT}.${TABLE}" --user "${USER_NAME}"
local_query "DROP TABLE ${VAULT_TYPO}.${TABLE}" --user "${USER_NAME}"
# The hidden objects are what the hint suggests to a user who can see them, so the checks above can fail.
echo "-- the same statements without ON CLUSTER, by a user who can see the hidden database"
local_query "DROP TABLE ${TENANT}.${TABLE}"
local_query "DROP TABLE ${VAULT_TYPO}.${TABLE}"
