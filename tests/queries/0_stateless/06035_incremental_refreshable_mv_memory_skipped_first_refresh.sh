#!/usr/bin/env bash
# Tags: atomic-database
# A streaming read of a `Memory` table that is skipped before it looks at the data (e.g. by a filter that is constant false
# when the query is planned) reports an empty cursor. An incremental refresh stores it, and the next refresh resumes from it:
# the empty cursor carries no position, so that read starts from the first block instead of failing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

# An explicitly empty cursor is the same as no cursor.
$STREAMING_CLIENT -q "
    CREATE TABLE src_explicit (v UInt64) ENGINE = Memory;
    INSERT INTO src_explicit VALUES (1);
    INSERT INTO src_explicit VALUES (2);
    SELECT v FROM src_explicit STREAM BOUNDED CURSOR {} ORDER BY v;
    DROP TABLE src_explicit;
"

# The filter is false until the time `gate`, which is evaluated as a constant when the query of a refresh is planned.
gate=$($CLICKHOUSE_CLIENT -q "SELECT toString(now64(3, 'UTC') + INTERVAL 3 SECOND)")

$STREAMING_CLIENT -q "
    CREATE TABLE src (v UInt64) ENGINE = Memory;
    CREATE TABLE tgt (v UInt64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO src VALUES (1);
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
        AS SELECT v FROM src WHERE now64(3, 'UTC') >= toDateTime64('${gate}', 3, 'UTC');
    SYSTEM REFRESH VIEW mv;
    SYSTEM WAIT VIEW mv;
"

# Wait for the gate to open (the first refresh above usually runs before it, so it reads nothing).
while [[ $($CLICKHOUSE_CLIENT -q "SELECT now64(3, 'UTC') >= toDateTime64('${gate}', 3, 'UTC')") != 1 ]]
do
    sleep 0.1
done

$STREAMING_CLIENT -q "
    INSERT INTO src VALUES (2);
    SYSTEM REFRESH VIEW mv;
    SYSTEM WAIT VIEW mv;
    SELECT v FROM tgt ORDER BY v;
    SELECT last_success_time IS NOT NULL, exception FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'mv';
    DROP TABLE mv;
    DROP TABLE tgt;
    DROP TABLE src;
"
