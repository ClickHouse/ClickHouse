#!/usr/bin/env bash

# The table of `CREATE TABLE ... AS f(...)` is built with full access, with nobody's grants to check.
# So whatever the arguments of `f` read has to be read with the grants of the user who runs the query,
# before the table is built, and the definition has to keep the values.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
secret_database="${CLICKHOUSE_DATABASE}_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${secret_database}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${secret_database};
    CREATE TABLE ${secret_database}.t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.t VALUES ('canary');
    CREATE TABLE own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO own VALUES ('mine');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
"

# Prints the name of the error, or the output of the query.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|BAD_ARGUMENTS" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE $1; ATTACH TABLE $1"
}

echo "--- a subquery in the arguments reads with the grants of the user"
as_user "SELECT * FROM values('x String', (SELECT s FROM ${secret_database}.t))"
as_user "CREATE TABLE leak_values AS values('x String', (SELECT s FROM ${secret_database}.t))"
as_user "CREATE TABLE leak_numbers AS numbers(assumeNotNull((SELECT count() FROM ${secret_database}.t)))"
as_user "CREATE TABLE leak_zeros AS zeros(assumeNotNull((SELECT count() FROM ${secret_database}.t)))"
as_user "CREATE TABLE leak_series AS generateSeries(1, assumeNotNull((SELECT count() FROM ${secret_database}.t)))"
as_user "CREATE TABLE leak_primes AS primes(assumeNotNull((SELECT count() FROM ${secret_database}.t)))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'leak%'"

echo "--- what the user may read is read once, by the query"
as_user "CREATE TABLE of_user AS values('x String', currentUser() = '${user}' ? 'the user' : 'somebody else', (SELECT s FROM own))"
as_user "SELECT * FROM of_user ORDER BY x"
reattach of_user
as_user "SELECT * FROM of_user ORDER BY x"

as_user "CREATE TABLE of_user_numbers AS numbers(1 + assumeNotNull((SELECT count() FROM own)))"
reattach of_user_numbers
as_user "SELECT count() FROM of_user_numbers"

echo "--- the values keep their types"
as_user "CREATE TABLE typed AS values((toDate('2020-01-01'), 1 + 1, toDecimal32('1.5', 2), [toUInt8(1)], 'a'))"
reattach typed
as_user "SELECT * APPLY toTypeName, * FROM typed FORMAT Vertical"

echo "--- an expression in the first argument is a row, not the structure"
as_user "CREATE TABLE rows AS values(concat('x', ' String'), 'b')"
reattach rows
as_user "SELECT * FROM rows ORDER BY ALL"

echo "--- EXPLAIN analyzes its query"
as_user "CREATE TABLE explained AS viewExplain('EXPLAIN', '', (SELECT (SELECT s FROM ${secret_database}.t)))"

echo "--- the target of remote on a local shard"
as_user "SELECT * FROM remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE remote_secret AS remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE remote_secret (s String) AS remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE remote_own (s String) AS remote('127.0.0.1', currentDatabase(), own)"
as_user "SELECT * FROM remote_own"
