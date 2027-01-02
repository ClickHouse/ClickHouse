#!/usr/bin/env bash

# `STREAM TAIL` on a `Memory` table skips the blocks that the table already has.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE m_tail (x String) ENGINE = Memory;
    INSERT INTO m_tail VALUES ('old');
"

echo "--- bounded"
$STREAMING_CLIENT -q "SELECT count() FROM m_tail STREAM BOUNDED TAIL"

echo "--- unbounded"
# The inserts repeat until the query has taken one.
$STREAMING_CLIENT -q "SELECT x FROM m_tail STREAM TAIL LIMIT 1" &
pid=$!
while kill -0 "$pid" 2>/dev/null
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO m_tail VALUES ('new')"
done
wait "$pid"

$CLICKHOUSE_CLIENT -q "DROP TABLE m_tail"
