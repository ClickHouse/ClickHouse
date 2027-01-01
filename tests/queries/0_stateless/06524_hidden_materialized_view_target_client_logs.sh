#!/usr/bin/env bash

# The target of a materialized view is in a database on another server.
# A user who can neither read the view nor write to it does not get the address of that server in the logs of the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

remote="${CLICKHOUSE_DATABASE}_remote"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
reader="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
client_with_logs="${CLICKHOUSE_CLIENT/--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=trace} --user $reader"

# The `Remote` database lists no tables. Otherwise a query of another test that lists the tables of all databases
# gets a warning in its logs when this test drops a table at that moment.
${CLICKHOUSE_CLIENT} -m -q "
    CREATE USER $definer, $reader NOT IDENTIFIED;
    CREATE TABLE source (x UInt8) ENGINE = Memory;
    CREATE DATABASE $remote;
    CREATE TABLE $remote.target (x UInt8) ENGINE = Memory;
    CREATE TABLE $remote.target_with_other_column (y UInt8) ENGINE = Memory;
    GRANT SELECT ON source TO $definer;
    GRANT SELECT, INSERT ON $remote.target, INSERT(y) ON $remote.target_with_other_column TO $definer;
    CREATE MATERIALIZED VIEW view TO $remote.target (x UInt8) DEFINER = $definer SQL SECURITY DEFINER AS SELECT x FROM source;
    CREATE MATERIALIZED VIEW view_with_other_column TO $remote.target_with_other_column (x UInt8) DEFINER = $definer SQL SECURITY DEFINER AS SELECT x AS y FROM source;
    CREATE TABLE merge_of_view (x UInt8) ENGINE = Merge(currentDatabase(), '^view\$');
    GRANT SHOW COLUMNS ON view, INSERT ON view_with_other_column TO $reader;
    GRANT SELECT ON merge_of_view TO $reader;
    DROP DATABASE $remote;
    CREATE DATABASE $remote ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', '${remote}_no_such_database', 'default', '');
"

logs="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.logs"

# The rows or the code of the error, then whether the logs have the address.
function query_with_logs()
{
    local query=$1 answer address="no address"
    answer=$($client_with_logs -q "$query" 2> "$logs" | tr -s '\n\t ' ' ')
    answer+=$(grep -m1 -o -E '\([A-Z_]+\)$' "$logs")
    grep -q -F '<Debug> executeQuery: ' "$logs" || address="no logs"
    grep -q -F '127.0.0.2' "$logs" && address="the address"
    printf '%s\n    %s: %s\n' "$query" "${answer% }" "$address"
}

for query in \
    "DESCRIBE TABLE view" \
    "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'view'" \
    "SELECT name, total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'view'" \
    "SELECT x FROM view" \
    "SELECT count() FROM view" \
    "EXPLAIN SELECT x FROM view" \
    "INSERT INTO view SELECT 1" \
    "INSERT INTO view SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1)" \
    "DESCRIBE TABLE merge(currentDatabase(), '^view\$')" \
    "SELECT x FROM merge(currentDatabase(), '^view\$')" \
    "SELECT x FROM merge_of_view" \
    "SELECT name, total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'merge_of_view'" \
    "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'merge_of_view'"
do
    query_with_logs "$query"
done

echo "-- The definer can only insert into a column that the view does not have"
query_with_logs "INSERT INTO view_with_other_column SETTINGS async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_max_ms = 50 VALUES (1)"

echo "-- A user who can read the view gets the address"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON view TO $reader"
query_with_logs "SELECT x FROM view"

rm "$logs"
${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE merge_of_view, view, view_with_other_column, source;
    DROP DATABASE $remote;
    DROP USER $definer, $reader;
"
