#!/usr/bin/env bash

# a shipped read needs no select grant on a column that only the row policy reads

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy ON t; DROP USER IF EXISTS $user; DROP TABLE IF EXISTS t"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    CREATE TABLE t (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number, number FROM numbers(10);
    GRANT SELECT(x), SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t TO $user;
    CREATE ROW POLICY policy ON t FOR SELECT USING y < 5 TO $user;
"

for sqp in 0 1; do
    $CLICKHOUSE_CLIENT -q "
        SET serialize_query_plan = $sqp, prefer_localhost_replica = 0;
        SELECT sum(x) FROM remote('127.0.0.2', ${CLICKHOUSE_DATABASE}, t, '$user', '');
        SELECT count() FROM remote('127.0.0.2', ${CLICKHOUSE_DATABASE}, t, '$user', '');
    "
    $CLICKHOUSE_CLIENT -q "
        SELECT sum(y) FROM remote('127.0.0.2', ${CLICKHOUSE_DATABASE}, t, '$user', '')
        SETTINGS serialize_query_plan = $sqp, prefer_localhost_replica = 0
    " 2>&1 | grep -o -m1 'ACCESS_DENIED'
done
