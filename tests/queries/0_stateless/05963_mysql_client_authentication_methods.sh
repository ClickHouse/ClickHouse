#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MySQL client and the MySQL compatibility port are not available in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MySQL client of ClickHouse connects to the MySQL compatibility port of the same server as users with
# different authentication methods. The server starts every handshake with `mysql_native_password` and
# switches to `sha256_password` for the users who need it, so the client has to follow the switch: it sends
# the password itself over TLS, and encrypts it with the RSA public key of the server otherwise.

USER_PREFIX="u_05963_${CLICKHOUSE_DATABASE}"
ADDRESS="${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_MYSQL}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${USER_PREFIX}_none, ${USER_PREFIX}_plaintext, ${USER_PREFIX}_sha256, ${USER_PREFIX}_double_sha1;
    CREATE USER ${USER_PREFIX}_none IDENTIFIED WITH no_password;
    CREATE USER ${USER_PREFIX}_plaintext IDENTIFIED WITH plaintext_password BY 'secret plaintext';
    CREATE USER ${USER_PREFIX}_sha256 IDENTIFIED WITH sha256_password BY 'secret sha256';
    CREATE USER ${USER_PREFIX}_double_sha1 IDENTIFIED WITH double_sha1_password BY 'secret double_sha1';
    -- The table function asks the server for the structure of the table and then reads the table.
    GRANT SELECT ON system.one, SELECT ON INFORMATION_SCHEMA.COLUMNS
        TO ${USER_PREFIX}_none, ${USER_PREFIX}_plaintext, ${USER_PREFIX}_sha256, ${USER_PREFIX}_double_sha1;
"

# Prints the row which was read, or whether the error is about the authentication.
function connect()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        SELECT dummy FROM mysql('${ADDRESS}', 'system', 'one', '${USER_PREFIX}_$1', '$2', SETTINGS connection_max_tries = 1)" 2>&1)
    if [ "$output" = "0" ]; then
        echo "$1: connected"
    elif grep -q -F -e "Authentication failed" -e "AUTHENTICATION_FAILED" -e "Access denied" <<< "$output"; then
        echo "$1: authentication failed"
    else
        echo "$1: unexpected output: $output"
    fi
}

connect none ''
connect plaintext 'secret plaintext'
connect plaintext 'wrong'
connect sha256 'secret sha256'
connect sha256 'wrong'
connect sha256 ''
connect double_sha1 'secret double_sha1'
connect double_sha1 'wrong'

$CLICKHOUSE_CLIENT -q "
    DROP USER ${USER_PREFIX}_none, ${USER_PREFIX}_plaintext, ${USER_PREFIX}_sha256, ${USER_PREFIX}_double_sha1"
