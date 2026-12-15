#!/usr/bin/env bash
# Tags: distributed

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src_local (x UInt64) ENGINE = Memory;
    CREATE TABLE dst_local (x UInt64) ENGINE = Memory;
    CREATE TABLE src_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), src_local);
    CREATE TABLE dst_dist (x UInt64) ENGINE = Remote('127.0.0.1', currentDatabase(), dst_local);
    INSERT INTO src_local VALUES (1), (2), (3);
"

queries=(
    "SELECT $CLICKHOUSE_DATABASE.src_dist.x * 10 FROM $CLICKHOUSE_DATABASE.src_dist WHERE $CLICKHOUSE_DATABASE.src_dist.x > 1"
    "SELECT $CLICKHOUSE_DATABASE.src_dist.* FROM $CLICKHOUSE_DATABASE.src_dist WHERE x < 3"
    "SELECT src_dist.x + 100 FROM $CLICKHOUSE_DATABASE.src_dist WHERE x + 1 IN src_dist"
    "SELECT x + 200 FROM src_dist WHERE x + 1 NOT IN src_dist"
)

for query in "${queries[@]}"
do
    for mode in 0 1 2
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO dst_dist $query SETTINGS parallel_distributed_insert_select = $mode"
        $CLICKHOUSE_CLIENT -q "SELECT $mode, arraySort(groupArray(x)) FROM dst_local"
        $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE dst_local"
    done
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE src_dist;
    DROP TABLE dst_dist;
    DROP TABLE src_local;
    DROP TABLE dst_local;
"
