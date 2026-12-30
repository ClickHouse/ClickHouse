#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: the failpoints are server-wide, and the test waits on them.
# no-fasttest: tests that run alone are kept out of the fast test.

# The columns of the target of an `Alias` table change while an INSERT into the alias is paused.
# The INSERT must store the same values as an INSERT into the target itself.
# https://github.com/ClickHouse/ClickHouse/issues/145498

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SINK_CREATED=insert_pause_before_reading_serialization_hints
BEFORE_SINK=alias_write_pause_before_sink_is_created

# With `enable_shared_storage_snapshot_in_query` the query remembers the old columns of the target, which hides a part of the problem.
SETTINGS="async_insert=0&enable_parsing_to_custom_serialization=1&enable_shared_storage_snapshot_in_query=0"

query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${SETTINGS}" --data-binary "$1"
}

cleanup()
{
    query "SYSTEM DISABLE FAILPOINT $SINK_CREATED"
    query "SYSTEM DISABLE FAILPOINT $BEFORE_SINK"
}
trap cleanup EXIT

change_during_insert()
{
    local failpoint=$1 insert=$2 change=$3
    query "SYSTEM ENABLE FAILPOINT $failpoint"
    query "$insert" &
    local insert_pid=$!
    timeout 60 ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SYSTEM WAIT FAILPOINT $failpoint PAUSE" || echo "$insert: not paused"
    query "$change"
    query "SYSTEM DISABLE FAILPOINT $failpoint"
    wait $insert_pid
}

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t1 (x Decimal(18, 2)) ENGINE = MergeTree ORDER BY tuple();
    CREATE MATERIALIZED VIEW view1 (x Decimal(18, 4)) ENGINE = MergeTree ORDER BY tuple() AS SELECT x FROM t1;
    CREATE TABLE a1 ENGINE = Alias(t1);

    CREATE TABLE t2 (x UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE a2 ENGINE = Alias(t2);

    CREATE TABLE t3 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE a3 ENGINE = Alias(t3);

    CREATE TABLE t4 (x Decimal(18, 2)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE a4 ENGINE = Alias(t4);

    CREATE TABLE t5 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE a5 ENGINE = Alias(t5);

    CREATE TABLE t6 (x Decimal(18, 2)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE other6 (x Decimal(18, 4)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE a6 ENGINE = Alias(t6);
    CREATE TABLE buffer6 (x Decimal(18, 2)) ENGINE = Buffer(currentDatabase(), a6, 1, 1, 1, 1000000, 1000000, 1000000000, 1000000000);
"

change_during_insert $SINK_CREATED "INSERT INTO a1 VALUES (1.5)" "ALTER TABLE t1 MODIFY COLUMN x Decimal(18, 4)"
change_during_insert $SINK_CREATED "INSERT INTO a2 VALUES (42)" "ALTER TABLE t2 MODIFY COLUMN x String"
# 2 is not in the Enum. An INSERT into the target itself is rejected too.
change_during_insert $SINK_CREATED "INSERT INTO a3 VALUES (2)" "ALTER TABLE t3 MODIFY COLUMN x Enum8('one' = 1)" | grep -o 'UNKNOWN_ELEMENT_OF_ENUM'
change_during_insert $BEFORE_SINK "INSERT INTO a4 SELECT 1.5" "ALTER TABLE t4 MODIFY COLUMN x Decimal(18, 4)"
change_during_insert $BEFORE_SINK "INSERT INTO a5 SELECT 1" "ALTER TABLE t5 ADD COLUMN y UInt8 DEFAULT 7"
# This INSERT returns at once, and the background flush of the buffer is paused.
change_during_insert $BEFORE_SINK "INSERT INTO buffer6 SELECT 1.5" "EXCHANGE TABLES t6 AND other6"

$CLICKHOUSE_CLIENT --query "
    SELECT 'Decimal to another scale', x FROM t1;
    SELECT 'The same, in a view of the target', x FROM view1;
    SELECT 'UInt64 to String', x, toTypeName(x) FROM t2;
    SELECT 'UInt8 to an Enum without this value, rows', count() FROM t3;
    SELECT 'Before the sink is created, Decimal to another scale', x FROM t4;
    SELECT 'Before the sink is created, a new column', x, y FROM t5;

    OPTIMIZE TABLE buffer6;
    SELECT 'Before the sink is created, flush of a Buffer', x FROM (SELECT x FROM t6 UNION ALL SELECT x FROM other6);

    DROP TABLE buffer6, a1, a2, a3, a4, a5, a6, view1, t1, t2, t3, t4, t5, t6, other6;
"
