#!/usr/bin/env bash
# Tags: no-random-detach
# Tag no-random-detach: concurrent inserts reattach the table while the background `STREAM TAIL` query resolves it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "CREATE TABLE t_streaming_tail (x String) ENGINE = MergeTree ORDER BY x SETTINGS $STREAMING_TABLE_SETTINGS"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_streaming_tail VALUES ('old')"

# TAIL skips the rows that the table already has.
$STREAMING_CLIENT -q "SELECT count() FROM t_streaming_tail STREAM BOUNDED TAIL"

# TAIL returns the rows inserted after the query has started. The inserts repeat until the query has taken one.
$STREAMING_CLIENT -q "SELECT x FROM t_streaming_tail STREAM TAIL LIMIT 1" &
pid=$!
while kill -0 "$pid" 2>/dev/null
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO t_streaming_tail VALUES ('new')"
done
wait "$pid"

$CLICKHOUSE_CLIENT -q "SELECT formatQuerySingleLine('SELECT * FROM t STREAM UNORDERED TAIL')"

# TAIL stands in the place of CURSOR.
$STREAMING_CLIENT -q "SELECT x FROM t_streaming_tail STREAM CURSOR {'all': {'block_number': 1}} TAIL" 2>&1 | grep -o -m1 "Syntax error"
