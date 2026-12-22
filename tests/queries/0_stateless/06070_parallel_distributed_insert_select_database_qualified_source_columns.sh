#!/usr/bin/env bash
# Tags: distributed, no-parallel

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src_local (x UInt64, arr Array(UInt64)) ENGINE = Memory;
    CREATE TABLE dst_local (x UInt64) ENGINE = Memory;
    CREATE TABLE src_dist (x UInt64, arr Array(UInt64)) ENGINE = Remote('127.0.0.1', currentDatabase(), src_local);
    CREATE TABLE dst_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), dst_local);
    INSERT INTO src_local VALUES (1, [1, 2]), (2, [2, 3]), (3, [3]);
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_source_x AS () -> src_dist.x;
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_add_x AS y -> y + src_dist.x;
"

queries=(
    "SELECT x + 100 FROM src_dist"
    "SELECT src_dist.x * 10 FROM src_dist WHERE src_dist.x > 1"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.x * 10 FROM $CLICKHOUSE_DATABASE.src_dist WHERE $CLICKHOUSE_DATABASE.src_dist.x > 1"
    "SELECT src_dist.* EXCEPT (arr) FROM src_dist WHERE x < 3"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.* EXCEPT (arr) FROM $CLICKHOUSE_DATABASE.src_dist WHERE x < 3"
    "SELECT src_dist.COLUMNS('^x\$') FROM src_dist WHERE x = 2"
    "SELECT z FROM src_dist ARRAY JOIN src_dist.arr AS z"
    "SELECT src_dist.x FROM src_dist AS s"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.x FROM $CLICKHOUSE_DATABASE.src_dist AS s"
    "SELECT t.* EXCEPT (arr) REPLACE (src_dist.x + 10 AS x) FROM src_dist AS t"
    "SELECT ${CLICKHOUSE_DATABASE}_source_x() FROM src_dist"
    "SELECT src_dist.x + arraySum(arrayMap(src_dist -> src_dist + 10, [toUInt64(1)])) FROM src_dist"
    "SELECT * EXCEPT (arr) APPLY ${CLICKHOUSE_DATABASE}_add_x FROM src_dist"
    "SELECT COLUMNS('^x\$') APPLY ${CLICKHOUSE_DATABASE}_add_x FROM src_dist"
    "SELECT arraySum(arrayMap(${CLICKHOUSE_DATABASE}_add_x, [x])) FROM src_dist"
    "SELECT arraySum(arrayMap(${CLICKHOUSE_DATABASE}_add_x, [x])) FROM src_dist AS ${CLICKHOUSE_DATABASE}_add_x"
    "SELECT argMin(x, src_dist.x) FROM src_dist"
)

for query in "${queries[@]}"
do
    for mode in 0 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist $query SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
    done
done

# A column named like the source table keeps its meaning
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tpl_local (x UInt64, tpl_dist Tuple(x UInt64)) ENGINE = Memory;
    CREATE TABLE tpl_dist (x UInt64, tpl_dist Tuple(x UInt64)) ENGINE = Remote('127.0.0.1', currentDatabase(), tpl_local);
    INSERT INTO tpl_local VALUES (1, tuple(42)), (2, tuple(43));
"

for mode in 0 1 2
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist SELECT tpl_dist.x FROM tpl_dist SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
done

# A column named like the source table keeps the parallel mode when the destination has no sharding key
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE multi_src_local (x UInt64, multi_src_dist Tuple(x UInt64)) ENGINE = Memory;
    CREATE TABLE multi_src_dist AS multi_src_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), multi_src_local);
    CREATE TABLE multi_dst_dist AS dst_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), dst_local);
    INSERT INTO multi_src_local VALUES (1, tuple(42)), (2, tuple(43));
"

$CLICKHOUSE_CLIENT -q "INSERT INTO multi_dst_dist SELECT multi_src_dist.x FROM multi_src_dist SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"

# A lambda argument named like the source table keeps the parallel mode when the destination has no sharding key
$CLICKHOUSE_CLIENT -q "INSERT INTO multi_dst_dist SELECT arraySum(arrayMap(multi_src_dist -> multi_src_dist.x, [tuple(42) :: Tuple(x UInt64)])) FROM multi_src_dist SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"

# A column named like the source table does not change what the qualifier means
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE shadow_local (x UInt64, shadow_dist UInt64) ENGINE = Memory;
    CREATE TABLE shadow_dist AS shadow_local ENGINE = Remote('127.0.0.1', currentDatabase(), shadow_local);
    INSERT INTO shadow_local VALUES (1, 42);
"

for mode in 0 1 2
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist SELECT shadow_dist.x FROM shadow_dist SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
done

# Mutually recursive functions end in an exception
$CLICKHOUSE_CLIENT -q "
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_cycle_f AS () -> ${CLICKHOUSE_DATABASE}_cycle_g();
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_cycle_g AS () -> ${CLICKHOUSE_DATABASE}_cycle_f();
"
$CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist SELECT ${CLICKHOUSE_DATABASE}_cycle_f() FROM src_dist SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1" 2>&1 | grep -q "Code: " && echo 'recursion rejected'

$CLICKHOUSE_CLIENT -q "
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_cycle_f;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_cycle_g;
    DROP TABLE shadow_dist;
    DROP TABLE shadow_local;
"

# Two shards and a destination with a sharding key: each shard aggregates its own rows in the parallel mode
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE key_src_local (x UInt64, ${CLICKHOUSE_DATABASE}_key_x UInt64 DEFAULT x) ENGINE = Memory;
    CREATE TABLE key_src AS key_src_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), key_src_local, x);
    CREATE TABLE key_dst AS dst_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), dst_local, x);
    INSERT INTO key_src_local (x) VALUES (1), (2);
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_key_x AS () -> key_src.x;
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_key_add AS y -> y + key_src.x;
"

key_queries=(
    "SELECT sum(arraySum(arrayMap(key_src -> key_src.x, [tuple(42) :: Tuple(x UInt64)]))) FROM key_src"
    "SELECT count(key_src.x) FROM key_src AS key_src"
    "SELECT count(key_src.x) FROM key_src"
    "SELECT count(${CLICKHOUSE_DATABASE}_key_x) FROM key_src"
    "WITH tuple(42) :: Tuple(x UInt64) AS key_src SELECT sum(key_src.x) FROM key_src"
    "SELECT sum(x) + (SELECT sum(key_src.number) FROM numbers(2) AS key_src) FROM key_src"
    "SELECT sum(x) + (SELECT sum(key_src.x) FROM (SELECT tuple(42) :: Tuple(x UInt64) AS key_src)) FROM key_src"
    "WITH y -> y + 1 AS ${CLICKHOUSE_DATABASE}_key_add SELECT sum(${CLICKHOUSE_DATABASE}_key_add(x)) FROM key_src"
    "SELECT (SELECT sum(${CLICKHOUSE_DATABASE}_key_add(x)) FROM ${CLICKHOUSE_DATABASE}.key_src_local AS key_src) + sum(${CLICKHOUSE_DATABASE}_key_add(x)) FROM key_src"
)

for query in "${key_queries[@]}"
do
    for mode in 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO key_dst $query SETTINGS parallel_distributed_insert_select = $mode, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
    done
done

# The shard keeps the qualifier when the remote table has the same name as the source
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_same;
    CREATE TABLE ${CLICKHOUSE_DATABASE}_same.same_src (x UInt64) ENGINE = Memory;
    CREATE TABLE same_src AS ${CLICKHOUSE_DATABASE}_same.same_src ENGINE = Remote('127.0.0.1,127.0.0.1', '${CLICKHOUSE_DATABASE}_same', same_src, x);
    INSERT INTO ${CLICKHOUSE_DATABASE}_same.same_src VALUES (1), (2);
"

for query in "SELECT count(same_src.x) FROM same_src" "SELECT count(${CLICKHOUSE_DATABASE}.same_src.x) FROM ${CLICKHOUSE_DATABASE}.same_src"
do
    for mode in 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO key_dst $query SETTINGS parallel_distributed_insert_select = $mode, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
    done
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE same_src;
    DROP DATABASE ${CLICKHOUSE_DATABASE}_same;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_key_add;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_key_x;
    DROP TABLE key_dst;
    DROP TABLE key_src;
    DROP TABLE key_src_local;
"

# A field of a tuple column named like the source table is not a table qualifier, so each shard still aggregates its own rows
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE field_src_local (field_src Tuple(x UInt64)) ENGINE = Memory;
    CREATE TABLE field_src AS field_src_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), field_src_local);
    CREATE TABLE field_dst AS dst_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), dst_local, x);
    INSERT INTO field_src_local VALUES (tuple(42)), (tuple(43));
"

for query in "SELECT sum(field_src.x) FROM field_src" "SELECT sum(tupleElement(field_src, 'x')) FROM field_src"
do
    for mode in 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO field_dst $query SETTINGS parallel_distributed_insert_select = $mode, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
    done
done

# A virtual column named like a function is a column, so each shard still aggregates its own rows
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE part_src_local (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE part_src AS part_src_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), part_src_local, x);
    INSERT INTO part_src_local VALUES (1), (2);
    CREATE FUNCTION _part AS () -> part_src.x;
"

for mode in 1 2
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO field_dst SELECT count(_part) FROM part_src SETTINGS parallel_distributed_insert_select = $mode, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
done

$CLICKHOUSE_CLIENT -q "
    DROP FUNCTION _part;
    DROP TABLE part_src;
    DROP TABLE part_src_local;
    DROP TABLE field_dst;
    DROP TABLE field_src;
    DROP TABLE field_src_local;
"

# An alias inside a scalar subquery does not hide a function of the same name outside of it
for mode in 0 1 2
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist SELECT arraySum(arrayMap(${CLICKHOUSE_DATABASE}_add_x, [x])) + (SELECT 0 AS ${CLICKHOUSE_DATABASE}_add_x) FROM src_dist SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1; SELECT $mode, arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
done

# A tuple column, a lambda alias and a database named like the source keep the parallel mode
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ms_local (x UInt64) ENGINE = Memory;
    CREATE TABLE ms_dist AS ms_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), ms_local);
    CREATE TABLE ms_dst AS dst_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), dst_local, x);
    CREATE TABLE ${CLICKHOUSE_DATABASE}_db_dist AS ms_local ENGINE = Remote('127.0.0.1,127.0.0.1', currentDatabase(), ms_local);
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_db_dist;
    CREATE TABLE ${CLICKHOUSE_DATABASE}_db_dist.lookup (x UInt64) ENGINE = Memory;
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_add_ms AS y -> y + ms_dist.x;
    INSERT INTO ms_local VALUES (1), (2);
    INSERT INTO ${CLICKHOUSE_DATABASE}_db_dist.lookup VALUES (1);
"

multi_queries=(
    "SELECT multi_src_dist.* APPLY sum FROM multi_src_dist"
    "WITH y -> y + 1 AS ${CLICKHOUSE_DATABASE}_add_ms SELECT * APPLY ${CLICKHOUSE_DATABASE}_add_ms APPLY sum FROM ms_dist"
    "SELECT sum(x) FROM ${CLICKHOUSE_DATABASE}_db_dist WHERE x IN ${CLICKHOUSE_DATABASE}_db_dist.lookup"
)

for query in "${multi_queries[@]}"
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO ms_dst $query SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 0, distributed_foreground_insert = 1; SELECT arraySort(groupArray(x)) FROM dst_local; TRUNCATE TABLE dst_local"
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE multi_dst_dist;
    DROP TABLE ms_dst;
    DROP TABLE ms_dist;
    DROP TABLE ms_local;
    DROP TABLE ${CLICKHOUSE_DATABASE}_db_dist;
    DROP DATABASE ${CLICKHOUSE_DATABASE}_db_dist;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_add_ms;
    DROP TABLE multi_src_dist;
    DROP TABLE multi_src_local;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_source_x;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_add_x;
    DROP TABLE tpl_dist;
    DROP TABLE tpl_local;
    DROP TABLE src_dist;
    DROP TABLE dst_dist;
    DROP TABLE src_local;
    DROP TABLE dst_local;
"
