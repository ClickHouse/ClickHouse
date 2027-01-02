#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: user manipulation is not supported there
# Tag no-replicated-database: the test relies on grants on the current database, and CREATE USER is executed on all the replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06155_${CLICKHOUSE_DATABASE}"
session="06155_session_${CLICKHOUSE_DATABASE}"

function admin()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

# login <password> <session_check> <query>: a request of the user in the named session
function login()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&password=$1&session_id=${session}&session_check=$2" -d "$3" 2>&1
}

# login_expect_error <password> <error> <query>: a request of the user without a session
function login_expect_error()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&password=$1" -d "$3" 2>&1 | grep -m1 -o "$2" | head -n 1
}

function cleanup()
{
    admin "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

cleanup
admin "CREATE TABLE protected (secret String) ENGINE = Memory"
admin "INSERT INTO protected VALUES ('CANARY')"
admin "CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'full_password', plaintext_password BY 'token_password' GRANTS (USAGE ON *.*), plaintext_password BY 'second_token_password' GRANTS (USAGE ON *.*), plaintext_password BY 'reader_password' GRANTS (SELECT ON ${CLICKHOUSE_DATABASE}.protected, CREATE TEMPORARY TABLE ON *.*, TABLE ENGINE ON Memory)"
admin "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.protected TO ${user}"
admin "GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}"
# Needed when table_engines_require_grant is enabled, as in the CI test config
admin "GRANT TABLE ENGINE ON Memory TO ${user}"

echo "-- The full credential copies the table into a temporary table of its named session"
login full_password 0 "CREATE TEMPORARY TABLE temp_secret ENGINE = Memory AS SELECT * FROM protected"
login full_password 1 "SELECT secret FROM temp_secret"

echo "-- The token can neither read the table nor create a temporary table"
login_expect_error token_password ACCESS_DENIED "SELECT secret FROM protected"
login_expect_error token_password ACCESS_DENIED "CREATE TEMPORARY TABLE denied (x UInt64) ENGINE = Memory"

echo "-- The token does not find the session of the full credential"
login token_password 1 "SELECT secret FROM temp_secret" | grep -m1 -o -E "SESSION_NOT_FOUND|CANARY" | head -n 1

# Temporary tables need no grant, so `ACCESS_DENIED` means that the name was looked up in the current database.
echo "-- With the same session_id, the token gets its own session without the temporary table"
login token_password 0 "SELECT secret FROM temp_secret" | grep -m1 -o -E "ACCESS_DENIED|CANARY" | head -n 1

echo "-- A method with the same GRANTS clause reattaches to the token's session"
login second_token_password 1 "SELECT secret FROM temp_secret" | grep -m1 -o -E "ACCESS_DENIED|SESSION_NOT_FOUND|CANARY" | head -n 1

echo "-- The session of the full credential still has the temporary table"
login full_password 1 "SELECT secret FROM temp_secret"

echo "-- A method with a different GRANTS clause gets its own session"
login reader_password 0 "CREATE TEMPORARY TABLE temp_reader ENGINE = Memory AS SELECT * FROM protected"
login reader_password 1 "SELECT secret FROM temp_reader"

echo "-- The token does not see the temporary table of a method with a different GRANTS clause"
login token_password 1 "SELECT secret FROM temp_reader" | grep -m1 -o -E "ACCESS_DENIED|SESSION_NOT_FOUND|CANARY" | head -n 1
