#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MySQL integration is not available in the fast test build.

# The MySQL source connects to this server, and a failed self-connect attempt is reported at Warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backend_user="${CLICKHOUSE_TEST_UNIQUE_NAME}_backend"

$CLICKHOUSE_CLIENT --multiquery --query "
    DROP USER IF EXISTS $backend_user;
    CREATE USER $backend_user IDENTIFIED WITH plaintext_password BY 'p' SETTINGS max_block_size = 1;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO $backend_user;
    CREATE VIEW slow_src AS SELECT number AS id, toString(number) AS value FROM numbers(5) WHERE sleepEachRow(1) = 0;
    CREATE DICTIONARY dict (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(HOST '127.0.0.1' PORT ${CLICKHOUSE_PORT_MYSQL} USER '$backend_user' PASSWORD 'p' DB '${CLICKHOUSE_DATABASE}' TABLE 'slow_src'))
        LAYOUT(DIRECT());"

# The read is still running when the dictionary is reloaded: its source holds the only reference to the pool of the old source.
$CLICKHOUSE_CLIENT --query "SELECT * FROM dict ORDER BY id" &
reader=$!

# Wait for the query that the dictionary source sends to this server.
while kill -0 $reader 2>/dev/null \
    && [ "$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE user = '$backend_user'")" = "0" ] \
    && [ $SECONDS -lt 120 ]; do
    sleep 0.1
done

$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY dict"
wait

$CLICKHOUSE_CLIENT --multiquery --query "
    DROP DICTIONARY dict;
    DROP USER $backend_user;"
