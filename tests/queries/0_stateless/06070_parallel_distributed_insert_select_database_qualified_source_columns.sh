#!/usr/bin/env bash
# Tags: distributed

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src_local (x UInt64, arr Array(UInt64)) ENGINE = Memory;
    CREATE TABLE dst_local (x UInt64) ENGINE = Memory;
    CREATE TABLE src_dist (x UInt64, arr Array(UInt64)) ENGINE = Remote('127.0.0.1', currentDatabase(), src_local);
    CREATE TABLE dst_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), dst_local);
    INSERT INTO src_local VALUES (1, [1, 2]), (2, [2, 3]), (3, [3]);
"

queries=(
    "SELECT x + 100 FROM src_dist"
    "SELECT src_dist.x * 10 FROM src_dist WHERE src_dist.x > 1"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.x * 10 FROM $CLICKHOUSE_DATABASE.src_dist WHERE $CLICKHOUSE_DATABASE.src_dist.x > 1"
    "SELECT src_dist.* EXCEPT (arr) FROM src_dist WHERE x < 3"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.* EXCEPT (arr) FROM $CLICKHOUSE_DATABASE.src_dist WHERE x < 3"
    "SELECT src_dist.COLUMNS('^x\$') FROM src_dist WHERE x = 2"
    "SELECT z FROM src_dist ARRAY JOIN src_dist.arr AS z"
    "SELECT src_dist.x + arraySum(arrayMap(src_dist -> src_dist + 10, [toUInt64(1)])) FROM src_dist"
)

for query in "${queries[@]}"
do
    for mode in 0 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist $query SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1"
        $CLICKHOUSE_CLIENT -q "SELECT $mode, arraySort(groupArray(x)) FROM dst_local"
        $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE dst_local"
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
    $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist SELECT tpl_dist.x FROM tpl_dist SETTINGS parallel_distributed_insert_select = $mode, distributed_foreground_insert = 1"
    $CLICKHOUSE_CLIENT -q "SELECT $mode, arraySort(groupArray(x)) FROM dst_local"
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE dst_local"
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE tpl_dist;
    DROP TABLE tpl_local;
    DROP TABLE src_dist;
    DROP TABLE dst_dist;
    DROP TABLE src_local;
    DROP TABLE dst_local;
"
