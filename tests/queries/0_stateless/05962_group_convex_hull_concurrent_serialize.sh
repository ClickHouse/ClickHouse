#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Serialization of a stored `groupConvexHull` state must not modify the shared state,
# because the same column of a `Memory` table can be serialized by several queries concurrently.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_hull_concurrent (s AggregateFunction(groupConvexHull, Point)) ENGINE = Memory;
    INSERT INTO t_hull_concurrent SELECT groupConvexHullState(1000)(((number % 1000)::Float64, intDiv(number, 1000)::Float64)::Point) FROM numbers(10000) GROUP BY number % 10;
"

for _ in {1..8}
do
    $CLICKHOUSE_CLIENT -q "SELECT s FROM t_hull_concurrent FORMAT Native" | md5sum &
done | sort | uniq | wc -l
wait

$CLICKHOUSE_CLIENT -q "SELECT wkt(groupConvexHullMerge(s)) FROM t_hull_concurrent"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_hull_concurrent"
