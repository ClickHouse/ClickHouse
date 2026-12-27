#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: user manipulation is not supported there
# Tag no-replicated-database: the test relies on grants on the current database, and CREATE USER is executed on all the replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A deprecated source privilege (`S3`, `URL`, `SOURCES`, `ARROW FLIGHT`) on `*.*` in the GRANTS clause of an authentication method
# is accepted like in the regular GRANT statement, and is stored exactly like `READ, WRITE ON <source>`.

user="u_06070_${CLICKHOUSE_DATABASE}"

function admin()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

function login()
{
    local password=$1
    shift
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&password=${password}" -d "$@"
}

function login_as()
{
    local name=$1
    local password=$2
    shift 2
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${name}&password=${password}" -d "$@"
}

function auth_grants()
{
    admin "SELECT auth_grants FROM system.users WHERE name = '$1'"
}

function cleanup()
{
    admin "DROP USER IF EXISTS ${user}, ${user}_ref, ${user}_2, ${user}_3, ${user}_eq, ${user}_eq2, ${user}_af, ${user}_af2"
}
trap cleanup EXIT

cleanup
admin "CREATE TABLE t1 (x UInt64) ENGINE = Memory"
admin "INSERT INTO t1 VALUES (1)"

echo "-- CREATE USER with GRANTS (S3 ON *.*)"
admin "CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'full', sha256_password BY 'token' GRANTS (S3 ON *.*)"
admin "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t1 TO ${user}"
auth_grants "${user}"

echo "-- It is stored like GRANTS (READ, WRITE ON S3)"
admin "CREATE USER ${user}_ref IDENTIFIED WITH plaintext_password BY 'p' GRANTS (READ, WRITE ON S3)"
admin "SELECT (SELECT auth_grants FROM system.users WHERE name = '${user}')[2] = (SELECT auth_grants FROM system.users WHERE name = '${user}_ref')[1]"

echo "-- The full credential can read t1, the limited one cannot"
login "full" "SELECT sum(x) FROM t1"
login "token" "SELECT sum(x) FROM t1" 2>&1 | grep -m1 -o "ACCESS_DENIED" | head -n 1

echo "-- GRANTS (SOURCES ON *.*)"
admin "CREATE USER ${user}_2 IDENTIFIED WITH plaintext_password BY 'p' GRANTS (SOURCES ON *.*)"
auth_grants "${user}_2"
admin "ALTER USER ${user}_2 ADD IDENTIFIED WITH plaintext_password BY 'p' GRANTS (READ, WRITE ON *)"
admin "SELECT length(auth_type) FROM system.users WHERE name = '${user}_2'"

echo "-- GRANTS (URL, S3 ON *.*)"
admin "CREATE USER ${user}_3 IDENTIFIED WITH plaintext_password BY 'p' GRANTS (URL, S3 ON *.*)"
auth_grants "${user}_3"

echo "-- ALTER USER ADD IDENTIFIED with GRANTS (S3 ON *.*)"
admin "ALTER USER ${user}_ref ADD IDENTIFIED WITH plaintext_password BY 'p5' GRANTS (S3 ON *.*)"
auth_grants "${user}_ref"

# Adding a method equal to an existing one replaces it instead of adding a second one.
echo "-- GRANTS (S3 ON *.*) and GRANTS (READ, WRITE ON S3) give equal authentication methods"
admin "CREATE USER ${user}_eq IDENTIFIED WITH plaintext_password BY 'same' GRANTS (READ, WRITE ON S3)"
admin "ALTER USER ${user}_eq ADD IDENTIFIED WITH plaintext_password BY 'same' GRANTS (S3 ON *.*)"
admin "SELECT length(auth_type) FROM system.users WHERE name = '${user}_eq'"
admin "CREATE USER ${user}_eq2 IDENTIFIED WITH plaintext_password BY 'same' GRANTS (S3 ON *.*)"
admin "ALTER USER ${user}_eq2 ADD IDENTIFIED WITH plaintext_password BY 'same' GRANTS (READ, WRITE ON S3)"
admin "SELECT length(auth_type) FROM system.users WHERE name = '${user}_eq2'"

echo "-- CREATE TOKEN GRANTS (S3 ON *.*)"
admin "GRANT CREATE TOKEN ON *.* TO ${user}"
login "full" "CREATE TOKEN GRANTS (S3 ON *.*) SETTINGS create_token_default_ttl_seconds = 0 FORMAT TSVRaw" | cut -f1 | grep -c -E '^[0-9A-Za-z]{32}$'
admin "SELECT auth_grants[-1] FROM system.users WHERE name = '${user}'"

echo "-- SHOW CREATE USER"
admin "SHOW CREATE USER ${user}_3" | sed "s/${user}_3/user3/g"

echo "-- GRANTS (ARROW FLIGHT ON *.*) is stored like GRANTS (READ, WRITE ON ARROW_FLIGHT)"
admin "CREATE USER ${user}_af IDENTIFIED WITH plaintext_password BY 'af_full', plaintext_password BY 'af_limited' GRANTS (ARROW FLIGHT ON *.*)"
auth_grants "${user}_af"
admin "ALTER USER ${user}_af ADD IDENTIFIED WITH plaintext_password BY 'af_limited' GRANTS (READ, WRITE ON ARROW_FLIGHT)"
admin "SELECT length(auth_type) FROM system.users WHERE name = '${user}_af'"

echo "-- GRANT ARROW FLIGHT ON *.* grants READ ON ARROW_FLIGHT, also through the limited credential"
admin "GRANT ARROW FLIGHT ON *.* TO ${user}_af"
login_as "${user}_af" "af_full" "CHECK GRANT READ ON ARROW_FLIGHT"
login_as "${user}_af" "af_limited" "CHECK GRANT READ ON ARROW_FLIGHT"

echo "-- REVOKE ARROW FLIGHT ON *.* revokes READ ON ARROW_FLIGHT"
admin "CREATE USER ${user}_af2 IDENTIFIED WITH plaintext_password BY 'af2'"
admin "GRANT READ ON ARROW_FLIGHT TO ${user}_af2"
admin "REVOKE ARROW FLIGHT ON *.* FROM ${user}_af2"
login_as "${user}_af2" "af2" "CHECK GRANT READ ON ARROW_FLIGHT"
