#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.
# Tag no-replicated-database: tables of the test are created from a named collection, which exists only on the server
# that the test talks to, so the other replicas of a `Replicated` database cannot create them.

# Connecting with the `mssql` table function to fake SQL Servers: encryption, the verification of the certificate,
# the login, redirects, named collections and settings.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"

# Runs queries that fail and prints what identifies every error: the number of the error of SQL Server, if it has one, and the name.
function errors()
{
    $CLICKHOUSE_CLIENT --ignore-error -q "$1" 2>&1 | grep -E "^Code: " | grep -o -E "reported the error [0-9]+|\([A-Z_]+\)$" | sed -E "N; s/\n\(MSSQL_ERROR\)/ (MSSQL_ERROR)/; P; D"
}

start_fake_mssql_server main
MAIN_PORT=$MSSQL_PORT
MAIN="'127.0.0.1:$MAIN_PORT', 'testdb', 'numbers'"

start_fake_mssql_server encrypted --encryption on
ENCRYPTED_PORT=$MSSQL_PORT

start_fake_mssql_server plain --encryption not_supported
PLAIN_PORT=$MSSQL_PORT

start_fake_mssql_server small_packets --packet-size 512
SMALL_PACKETS_PORT=$MSSQL_PORT

start_fake_mssql_server redirect --redirect-to "$MAIN_PORT"
REDIRECT_PORT=$MSSQL_PORT

start_fake_mssql_server redirect_twice --redirect-to "$REDIRECT_PORT"
REDIRECT_TWICE_PORT=$MSSQL_PORT

# A port that nobody listens on. It is kept by a process, so that no other test gets it meanwhile.
start_fake_mssql_server closed --bind-only
CLOSED_PORT=$MSSQL_PORT

echo "--- Everything is encrypted by default, also if the server would encrypt only the login"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mssql($MAIN, $LOGIN, $OPTIONS)"
mssql_new_log_lines main '^pre-login|^login'

echo "--- Only the login is encrypted on request; a server that requires encryption encrypts everything anyway"
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM mssql($MAIN, $LOGIN, $OPTIONS, encrypt = 'optional');
    SELECT count() FROM mssql('127.0.0.1:$ENCRYPTED_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS, encrypt = 'optional');"
mssql_new_log_lines main '^pre-login'

echo "--- The certificate of the server is verified by default"
errors "
    SELECT count() FROM mssql($MAIN, $LOGIN);
    SELECT count() FROM mssql($MAIN, $LOGIN, SETTINGS encrypt = 'optional');"

echo "--- A server without encryption: the login is not sent"
errors "
    SELECT count() FROM mssql('127.0.0.1:$PLAIN_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS);
    SELECT count() FROM mssql('127.0.0.1:$PLAIN_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS, encrypt = 'optional');"
grep -c '^login' "$MSSQL_TEST_DIR/plain/log"

echo "--- The login: a wrong password, an unknown user, an unknown database, a name that is too long"
errors "
    SELECT count() FROM mssql($MAIN, 'tester', 'wrong', $OPTIONS);
    SELECT count() FROM mssql($MAIN, 'nobody', 'Pass word 😀', $OPTIONS);
    SELECT count() FROM mssql('127.0.0.1:$MAIN_PORT', 'no_such_database', 'numbers', $LOGIN, $OPTIONS);
    SELECT count() FROM mssql($MAIN, '$(printf 'u%.0s' {1..129})', '', $OPTIONS);"

echo "--- The names are limited to 128 characters, not bytes: units of UTF-16, of which a character outside of the basic plane is two"
errors "
    SELECT count() FROM mssql($MAIN, repeat('é', 128), 'wrong', $OPTIONS);
    SELECT count() FROM mssql($MAIN, repeat('é', 129), 'wrong', $OPTIONS);
    SELECT count() FROM mssql($MAIN, repeat('😀', 64), 'wrong', $OPTIONS);
    SELECT count() FROM mssql($MAIN, repeat('😀', 65), 'wrong', $OPTIONS);"

echo "--- A small packet size chosen by the server"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(length(payload)) FROM mssql('127.0.0.1:$SMALL_PACKETS_PORT', 'testdb', 'big', $LOGIN, $OPTIONS);
    INSERT INTO TABLE FUNCTION mssql('127.0.0.1:$SMALL_PACKETS_PORT', 'testdb', 'sink', $LOGIN, $OPTIONS) (id, c_nvarchar) SELECT number, repeat('ю', 1000) FROM numbers(10);"
grep -E '^bulk load' "$MSSQL_TEST_DIR/small_packets/log"

echo "--- A redirect, as the gateway of Azure SQL does it, is followed once"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mssql('127.0.0.1:$REDIRECT_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS)"
grep -c 'redirected' "$MSSQL_TEST_DIR/redirect/log"
errors "SELECT count() FROM mssql('127.0.0.1:$REDIRECT_TWICE_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS)"

echo "--- A redirect that comes outside of the encrypted channel is not followed"
errors "SELECT count() FROM mssql('127.0.0.1:$REDIRECT_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS, encrypt = 'optional')"

echo "--- Nobody listens"
errors "SELECT count() FROM mssql('127.0.0.1:$CLOSED_PORT', 'testdb', 'numbers', $LOGIN, $OPTIONS)"

echo "--- A query is interrupted while its connection is being made, long before the timeout of the connection"
start_fake_mssql_server silent --silent
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_silent (id Int32) ENGINE = MSSQL('127.0.0.1:$MSSQL_PORT', 'testdb', 'numbers', $LOGIN)
    SETTINGS trust_server_certificate = 1, connect_timeout = 600"
SECONDS=0
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mssql_silent SETTINGS max_execution_time = 1" > /dev/null 2>&1 || echo "the query failed"
[ "$SECONDS" -lt 300 ] && echo "it did not wait for the timeout of the connection"
grep -c '^connection: accepted' "$MSSQL_TEST_DIR/silent/log"
$CLICKHOUSE_CLIENT -q "DROP TABLE mssql_silent"

echo "--- A named collection"
COLLECTION="mssql_${CLICKHOUSE_TEST_UNIQUE_NAME}"
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION $COLLECTION AS host = '127.0.0.1', port = $MAIN_PORT, user = 'tester', password = 'Pass word 😀', database = 'testdb', trust_server_certificate = 1;
    SELECT count() FROM mssql($COLLECTION, table = 'numbers');
    SELECT count() FROM mssql($COLLECTION, query = 'SELECT TOP 2 * FROM numbers');
    CREATE TABLE mssql_collection ENGINE = MSSQL($COLLECTION, table = 'numbers', schema = 'dbo');
    SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'mssql_collection' ORDER BY position;
    DROP TABLE mssql_collection;"
# The last one: a port above 65535 is not taken modulo 65536, which would be the port of the server here.
errors "
    SELECT count() FROM mssql($COLLECTION, table = 'numbers', query = 'SELECT 1');
    SELECT count() FROM mssql($COLLECTION, table = 'numbers', no_such_key = 1);
    SELECT count() FROM mssql($COLLECTION);
    SELECT count() FROM mssql($COLLECTION, table = 'numbers', port = $((MAIN_PORT + 65536)));"

echo "--- A table that is created from the table function depends on its named collection"
$CLICKHOUSE_CLIENT -q "CREATE TABLE mssql_collection_function (id Int32) AS mssql($COLLECTION, table = 'numbers')"
errors "DROP NAMED COLLECTION $COLLECTION"
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE mssql_collection_function;
    ATTACH TABLE mssql_collection_function;
    SELECT count() FROM mssql_collection_function;
    DROP TABLE mssql_collection_function;
    DROP NAMED COLLECTION $COLLECTION"

echo "--- Arguments and settings"
errors "
    SELECT count() FROM mssql('127.0.0.1:$MAIN_PORT', 'testdb', 'numbers', 'tester');
    SELECT count() FROM mssql($MAIN, $LOGIN, 'dbo', 'extra', $OPTIONS);
    SELECT count() FROM mssql($MAIN, $LOGIN, SETTINGS encrypt = 'strict');
    SELECT count() FROM mssql($MAIN, $LOGIN, $OPTIONS, connection_pool_size = 0);
    SELECT count() FROM mssql($MAIN, $LOGIN, SETTINGS no_such_setting = 1);"

echo "--- The other settings; the password is hidden"
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM mssql($MAIN, $LOGIN, $OPTIONS, connect_timeout = 5, read_write_timeout = 60, connection_pool_size = 2, connection_wait_timeout = 1);
    CREATE TABLE mssql_secret (id Int32) ENGINE = MSSQL($MAIN, $LOGIN) $OPTIONS;
    SELECT replaceRegexpOne(engine_full, ':[0-9]+', ':PORT') FROM system.tables WHERE database = currentDatabase() AND name = 'mssql_secret';
    DROP TABLE mssql_secret;"
