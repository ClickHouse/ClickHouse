#!/usr/bin/env bash
# Tags: atomic-database
# atomic-database: the view must refresh on its own, without coordination with other replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the status of the view once it is the expected one.
wait_status()
{
    local expected=$1
    local status=""
    for _ in {1..600}
    do
        status=$($CLICKHOUSE_CLIENT -q "SELECT status FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'mv'")
        [ "$status" = "$expected" ] && break
        sleep 0.1
    done
    echo "$status"
}

# Without `EMPTY` the view is refreshed right after it is created, unless that is not allowed.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE target (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR SETTINGS allow_refresh = 0 TO target AS SELECT toUInt64(1) AS x;"
wait_status RefreshNotAllowed

# A requested refresh does not start either, and waiting for it does not hang.
$CLICKHOUSE_CLIENT -q "
    SYSTEM REFRESH VIEW mv;
    SYSTEM WAIT VIEW mv;
    SELECT count() FROM target;"

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE mv MODIFY REFRESH EVERY 1 YEAR SETTINGS allow_refresh = 1;
    SYSTEM WAIT VIEW mv;
    SELECT count() FROM target;"
wait_status Scheduled

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv;
    DROP TABLE target;"
