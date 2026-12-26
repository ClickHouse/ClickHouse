#!/usr/bin/env bash
# Tags: no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t_streaming_proctime (p UInt8, x UInt64)
    ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
    SETTINGS $STREAMING_TABLE_SETTINGS"

# One row in each of 16 partitions.
$CLICKHOUSE_CLIENT -q "INSERT INTO t_streaming_proctime SELECT number, 1 FROM numbers(16)"

# The time of a row is the time at which it is read.
$STREAMING_CLIENT -q "
    SELECT DISTINCT toTypeName(timeAttribute()), abs(dateDiff('second', timeAttribute(), now64(3))) < 60
    FROM t_streaming_proctime STREAM BOUNDED PROCTIME"

# A window closes when the clock passes its end, with no new rows.
$STREAMING_CLIENT -q "
    SELECT count() > 0
    FROM t_streaming_proctime STREAM PROCTIME TUMBLE INTERVAL 1 SECOND
    LIMIT 1
    SETTINGS max_threads = 4"

$CLICKHOUSE_CLIENT -q "SELECT formatQuerySingleLine('SELECT * FROM t STREAM PROCTIME TUMBLE INTERVAL 1 SECOND')"

# PROCTIME stands in the place of WATERMARK ...
$STREAMING_CLIENT -q "SELECT x FROM t_streaming_proctime STREAM WATERMARK FOR x AS x PROCTIME" 2>&1 | grep -o -m1 "Syntax error"

# ... and has no IDLE TIMEOUT.
$STREAMING_CLIENT -q "SELECT x FROM t_streaming_proctime STREAM PROCTIME IDLE TIMEOUT INTERVAL 1 SECOND" 2>&1 | grep -o -m1 "Syntax error"

# The interval at which a PROCTIME stream moves its watermark cannot be zero.
$STREAMING_CLIENT -q "SELECT x FROM t_streaming_proctime STREAM BOUNDED PROCTIME SETTINGS streaming_queries_proctime_watermark_interval_ms = 0" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"

# The time of a row does not depend on the order of the rows, so PROCTIME can be UNORDERED.
$STREAMING_CLIENT -q "SELECT count() FROM t_streaming_proctime STREAM BOUNDED UNORDERED PROCTIME"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_streaming_proctime"
