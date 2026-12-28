#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas, no-random-settings, no-random-merge-tree-settings

# Several JSON functions of the same column of a query are evaluated with a single parsing, see `FuseJSONFunctionsPass`.
# The results must not change, so every query is run with and without the optimization, and the results are compared.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -n <<'EOF'
DROP TABLE IF EXISTS t_fuse_json_mv;
DROP TABLE IF EXISTS t_fuse_json_view;
DROP TABLE IF EXISTS t_fuse_json_projection_view;
DROP TABLE IF EXISTS t_fuse_json_sorting_view;
DROP TABLE IF EXISTS t_fuse_json_sorting;
DROP TABLE IF EXISTS t_fuse_json_partition;
DROP TABLE IF EXISTS t_fuse_json;
DROP TABLE IF EXISTS t_fuse_json_nullable;
DROP TABLE IF EXISTS t_fuse_json_projection;
DROP TABLE IF EXISTS t_fuse_json_index;

CREATE TABLE t_fuse_json (id UInt32, data String, other String) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_fuse_json VALUES
    (1, '{"a": 1, "b": "text", "c": [1, 2, 3], "d": {"e": true, "f": null}, "g": 1.5, "h": "x\\"y"}', '{"k": 1}'),
    (2, '{"a": "7", "b": 3, "c": [], "d": {"e": false}, "g": "2.5"}', '{"k": "v"}'),
    (3, '{"a": -5, "b": null, "c": "str", "d": [], "g": 1e3}', '{"k": null}'),
    (4, '[1, 2, 3]', '[]'),
    (5, 'not json', ''),
    (6, '', '{}'),
    (7, '{"a": 18446744073709551615, "b": "\\u00e9\\n", "dup": 1, "dup": 2}', '{"k": [1, 2]}'),
    (8, '{"d": {"e": 1}, "c": [{"x": 1}, {"x": 2}], "a": true}', '{"k": {"x": 1}}'),
    (9, '{"a": 1.9, "b": {"nested": "v"}, "c": [[1, 2], [3]]}', '{"k": 2.5}'),
    (10, '  {"a": 5}  ', '{"k": "5"}'),
    (11, '{"a": 1} trailing', '{"k": true}'),
    (12, '{"A": 1, "a": 2}', '{"K": 1}');

CREATE TABLE t_fuse_json_nullable (id UInt32, data Nullable(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_fuse_json_nullable SELECT id, if(id % 3 = 0, NULL, data) FROM t_fuse_json;

CREATE TABLE t_fuse_json_projection
(
    id UInt32,
    data String,
    PROJECTION p (SELECT JSONExtractString(data, 'b') AS b, count() GROUP BY b)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_fuse_json_projection SELECT id, data FROM t_fuse_json;

CREATE TABLE t_fuse_json_index
(
    id UInt32,
    data String,
    INDEX idx abs(JSONExtractInt(data, 'a')) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 4;
INSERT INTO t_fuse_json_index SELECT number, format('{{"a": {}, "b": {}, "c": {}}}', number, number * 2, number * 3) FROM numbers(40);

CREATE VIEW t_fuse_json_view AS SELECT * FROM t_fuse_json;
CREATE VIEW t_fuse_json_projection_view AS SELECT * FROM t_fuse_json_projection;
CREATE MATERIALIZED VIEW t_fuse_json_mv TO t_fuse_json_projection AS SELECT id, data FROM t_fuse_json;

CREATE TABLE t_fuse_json_sorting (id UInt32, data String) ENGINE = MergeTree ORDER BY (JSONExtractInt(data, 'a'), JSONExtractInt(data, 'b'));
INSERT INTO t_fuse_json_sorting SELECT id, data FROM t_fuse_json;
CREATE VIEW t_fuse_json_sorting_view AS SELECT * FROM t_fuse_json_sorting;

CREATE TABLE t_fuse_json_partition (id UInt32, data String) ENGINE = MergeTree PARTITION BY JSONExtractInt(data, 'a') % 3 ORDER BY id;
INSERT INTO t_fuse_json_partition SELECT id, data FROM t_fuse_json;
EOF

# The results of the query are the same with and without the optimization.
check()
{
    local label="$1"
    local query="$2"
    local plain fused
    plain=$($CLICKHOUSE_CLIENT --optimize_fuse_json_functions 0 --format TSVWithNamesAndTypes -q "$query" 2>&1)
    fused=$($CLICKHOUSE_CLIENT --optimize_fuse_json_functions 1 --format TSVWithNamesAndTypes -q "$query" 2>&1)

    if [[ "$plain" == *Exception* ]]; then
        echo "$label: FAILED: $plain"
    elif [ "$plain" == "$fused" ]; then
        echo "$label: same"
    else
        echo "$label: DIFFERENT"
        echo "$plain"
        echo "$fused"
    fi
}

# Whether the optimization rewrites the query.
is_fused()
{
    local label="$1"
    local query="$2"
    local plan
    plan=$($CLICKHOUSE_CLIENT --optimize_fuse_json_functions 1 -q "EXPLAIN SYNTAX run_query_tree_passes = 1 $query" 2>&1)

    if [[ "$plan" == *__JSONFused* ]]; then
        echo "$label: fused"
    else
        echo "$label: not fused"
    fi
}

# The number of granules that the skip index leaves, or that it is not used.
index_granules()
{
    local label="$1"
    local query="$2"
    local granules
    granules=$($CLICKHOUSE_CLIENT --optimize_fuse_json_functions 1 -q "EXPLAIN indexes = 1 $query" | grep -A4 'Name: idx' | grep -o 'Granules: .*')
    echo "$label: ${granules:-index not used}"
}

many_calls=""
for i in $(seq 1 40); do
    many_calls="$many_calls, JSONExtractInt(data, 'c', $i)"
done

echo "-- values"
$CLICKHOUSE_CLIENT --optimize_fuse_json_functions 1 -q "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json WHERE id < 4 ORDER BY id"

echo "-- results"
check "numbers" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractUInt(data, 'a'), JSONExtractFloat(data, 'g'), JSONExtractBool(data, 'd', 'e') FROM t_fuse_json ORDER BY id"
check "strings" "SELECT id, JSONExtractString(data, 'b'), JSONExtractString(data, 'h'), JSONExtractString(data, 'd', 'e'), JSONExtractString(data, 'c', 1) FROM t_fuse_json ORDER BY id"
check "paths" "SELECT id, JSONExtractInt(data, 'c', 2), JSONExtractInt(data, 'c', -1), JSONExtractInt(data, 'c', 1, 'x'), JSONExtractInt(data, 1), JSONExtractInt(data, toUInt8(1)), JSONExtractInt(data, -1) FROM t_fuse_json ORDER BY id"
check "raw, has, length, type" "SELECT id, JSONExtractRaw(data, 'd'), JSONHas(data, 'a'), JSONHas(data, 'd', 'f'), JSONLength(data), JSONLength(data, 'c'), JSONType(data), JSONType(data, 'a') FROM t_fuse_json ORDER BY id"
check "generic" "SELECT id, JSONExtract(data, 'a', 'Int32'), JSONExtract(data, 'c', 'Array(UInt8)'), JSONExtract(data, 'b', 'Nullable(String)'), JSONExtract(data, 'd', 'Tuple(e Bool, f Nullable(Int8))'), JSONExtract(data, 'g', 'Float32'), JSONExtract(data, 'a', 'String'), JSONExtract(data, 'a', 'LowCardinality(String)') FROM t_fuse_json ORDER BY id"
check "two columns" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractInt(other, 'k'), JSONExtractString(data, 'b'), JSONExtractString(other, 'k') FROM t_fuse_json ORDER BY id"
check "the same call twice" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractInt(data, 'a') + 1, JSONExtractString(data, 'b') FROM t_fuse_json ORDER BY id"
check "aliases" "SELECT id, JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, a + 1 AS c FROM t_fuse_json ORDER BY a, b, id"
check "group by" "SELECT JSONExtractString(data, 'b') AS b, sum(JSONExtractInt(data, 'a')) AS s, count() FROM t_fuse_json GROUP BY b ORDER BY b"
check "group by the calls" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json GROUP BY a, b ORDER BY a, b"
check "having" "SELECT JSONExtractString(data, 'b') AS k, sum(JSONExtractInt(data, 'a')) FROM t_fuse_json GROUP BY k HAVING sum(JSONExtractInt(data, 'a')) > 0 ORDER BY k"
check "order by" "SELECT id, JSONExtractInt(data, 'a') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a') DESC, JSONExtractString(data, 'b'), id"
check "where" "SELECT id, JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json WHERE a > 0 AND JSONExtractString(data, 'b') != '' ORDER BY id"
check "prewhere" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json PREWHERE JSONExtractInt(data, 'a') > 0 ORDER BY id"
check "window" "SELECT id, sum(JSONExtractInt(data, 'a')) OVER (PARTITION BY JSONExtractString(data, 'b')) FROM t_fuse_json ORDER BY id"
check "subquery" "SELECT a, b FROM (SELECT id, JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json) ORDER BY id"
check "union" "SELECT * FROM (SELECT id, JSONExtractInt(data, 'a') AS x, JSONExtractString(data, 'b') AS y FROM t_fuse_json UNION ALL SELECT id, JSONExtractInt(other, 'k'), JSONExtractString(other, 'k') FROM t_fuse_json) ORDER BY id, x, y"
check "join" "SELECT l.id, JSONExtractInt(l.data, 'a'), JSONExtractString(l.data, 'b'), JSONExtractInt(r.data, 'a'), JSONExtractString(r.data, 'b') FROM t_fuse_json AS l INNER JOIN t_fuse_json AS r ON l.id = r.id ORDER BY l.id"
check "lambda" "SELECT id, arrayMap(x -> JSONExtractInt(x, 'a') + JSONExtractInt(x, 'a'), [data]), arrayMap(x -> JSONExtractString(x, 'b'), [data]) FROM t_fuse_json ORDER BY id"
check "lambda uses keys" "SELECT arrayMap(x -> x + JSONExtractInt(data, 'a'), [1]) AS r, JSONExtractString(data, 'b') AS b, JSONExtractFloat(data, 'g') AS g FROM t_fuse_json GROUP BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') ORDER BY b, r, g"
check "constant" "SELECT JSONExtractInt('{\"a\": 1, \"b\": 2}', 'a'), JSONExtractInt('{\"a\": 1, \"b\": 2}', 'b')"
check "nested" "SELECT id, JSONExtractString(JSONExtractRaw(data, 'd'), 'e'), JSONExtractInt(JSONExtractRaw(data, 'd'), 'e'), JSONExtractInt(data, 'a') FROM t_fuse_json ORDER BY id"
check "nullable" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json_nullable ORDER BY id"
check "projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_projection GROUP BY b, a ORDER BY b, a"
check "remote" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM remote('127.0.0.{1,2}', currentDatabase(), t_fuse_json) ORDER BY id"
check "rapidjson" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractRaw(data, 'c'), JSONHas(data, 'd') FROM t_fuse_json ORDER BY id SETTINGS allow_simdjson = 0"
check "limit" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json ORDER BY id LIMIT 3, 5"
check "interpolate" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) ORDER BY a WITH FILL INTERPOLATE (b AS b + JSONExtractInt(j, 'a'))"
check "interpolate group by" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b, count() FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY a, b ORDER BY a WITH FILL INTERPOLATE (b AS b + JSONExtractInt(j, 'a'))"
check "constant column" "SELECT isConstant(JSONExtractInt(j, 'a')), isConstant(JSONExtractString(j, 'b')) FROM (SELECT '{\"a\": 1, \"b\": \"x\"}' AS j FROM numbers(3))"
check "constant column aggregated" "SELECT sum(JSONExtractInt(j, 'a')), sum(JSONExtractInt(j, 'b')) FROM (SELECT '{\"a\": 1, \"b\": 2}' AS j FROM numbers(1000))"
check "shared where" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index WHERE k = 25 ORDER BY id"
check "shared prewhere" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index PREWHERE k = 25 ORDER BY id"
check "top n" "SELECT id, JSONExtract(data, 'c', 'Array(UInt8)') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a'), id LIMIT 3"
check "order by and projection" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a'), id"
check "window and projection" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), row_number() OVER (ORDER BY JSONExtractFloat(data, 'g'), id) FROM t_fuse_json ORDER BY id"
check "short-circuit" "SELECT id, if(JSONHas(data, 'a'), JSONExtractInt(data, 'a'), JSONExtractInt(data, 'c', 1)), JSONExtractString(data, 'b') FROM t_fuse_json ORDER BY id"
check "where and other calls" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') FROM t_fuse_json WHERE JSONExtractInt(data, 'a') > 0 ORDER BY id"
check "qualify" "SELECT id, JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json QUALIFY row_number() OVER (ORDER BY id) < 8 AND a > -10 ORDER BY id"
check "limit until" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY a, b ORDER BY a LIMIT UNTIL a >= 3"
check "limit after" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY a, b ORDER BY a LIMIT AFTER a >= 1"
check "grouped top n" "SELECT JSONExtract(data, 'c', 'Array(UInt8)'), count() FROM t_fuse_json GROUP BY data ORDER BY JSONExtractInt(data, 'a'), data LIMIT 3"
check "grouped having" "SELECT JSONExtract(data, 'c', 'Array(UInt8)'), count() FROM t_fuse_json GROUP BY data HAVING JSONExtractInt(data, 'a') > 0 ORDER BY data"
check "grouped projection" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY data ORDER BY data"
check "rollup" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json GROUP BY ROLLUP(JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')) ORDER BY ALL"
check "rollup uses nulls" "SELECT j, JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b, arrayMap(x -> x + JSONExtractInt(j, 'a'), [1]) AS r, count() FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY j, JSONExtractInt(j, 'a'), JSONExtractInt(j, 'b') WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1"
check "rollup uses nulls without the document" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b, arrayMap(x -> x + JSONExtractInt(j, 'a'), [1]) AS r, count() FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY JSONExtractInt(j, 'a'), JSONExtractInt(j, 'b') WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1"
check "cube uses nulls" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json GROUP BY CUBE(JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')) ORDER BY ALL SETTINGS group_by_use_nulls = 1"
check "grouping sets uses nulls" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json GROUP BY GROUPING SETS ((JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')), (JSONExtractInt(data, 'a')), ()) ORDER BY ALL SETTINGS group_by_use_nulls = 1"
check "totals" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json GROUP BY a, b WITH TOTALS ORDER BY a, b"
check "totals uses nulls" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b, count() FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY a, b WITH TOTALS ORDER BY a, b SETTINGS group_by_use_nulls = 1"
check "totals uses nulls in a lambda" "SELECT arrayMap(x -> x + JSONExtractInt(j, 'a'), [1]) AS r, count() FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY j, JSONExtractInt(j, 'a'), JSONExtractInt(j, 'b') WITH TOTALS ORDER BY r SETTINGS group_by_use_nulls = 1"
check "view" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json_view ORDER BY id"
check "subquery of a table" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM (SELECT * FROM t_fuse_json) ORDER BY id"
check "view of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_projection_view GROUP BY b, a ORDER BY b, a"
check "subquery of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM (SELECT * FROM t_fuse_json_projection) GROUP BY b, a ORDER BY b, a"
check "materialized view of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_mv GROUP BY b, a ORDER BY b, a"
check "sorting key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractInt(data, 'b') AS b FROM t_fuse_json_sorting ORDER BY a, b LIMIT 5"
check "view of a table with a sorting key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractInt(data, 'b') AS b FROM t_fuse_json_sorting_view ORDER BY a, b LIMIT 5"
check "partition key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b, count() FROM t_fuse_json_partition GROUP BY a, b ORDER BY a, b SETTINGS allow_aggregate_partitions_independently = 1"
check "merge" "SELECT id, JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM merge(currentDatabase(), '^t_fuse_json\$') ORDER BY id"
check "many calls" "SELECT id${many_calls} FROM t_fuse_json ORDER BY id"

echo "-- rewritten"
is_fused "numbers" "SELECT JSONExtractInt(data, 'a'), JSONExtractFloat(data, 'g') FROM t_fuse_json"
is_fused "generic" "SELECT JSONExtract(data, 'a', 'Int32'), JSONExtract(data, 'c', 'Array(UInt8)'), JSONHas(data, 'a') FROM t_fuse_json"
is_fused "group by" "SELECT JSONExtractString(data, 'b') AS b, sum(JSONExtractInt(data, 'a')) FROM t_fuse_json GROUP BY b"
is_fused "order by" "SELECT id FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')"
is_fused "subquery" "SELECT a, b FROM (SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json)"
is_fused "two columns" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractInt(other, 'k'), JSONExtractString(other, 'k') FROM t_fuse_json"
is_fused "lambda uses keys" "SELECT arrayMap(x -> x + JSONExtractInt(data, 'a'), [1]), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') FROM t_fuse_json GROUP BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g')"
is_fused "order by and projection" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')"
is_fused "projection next to order by" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a')"
is_fused "window and projection" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), row_number() OVER (ORDER BY JSONExtractFloat(data, 'g')) FROM t_fuse_json"
is_fused "shared where and other calls" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index WHERE k = 25"
is_fused "where and other calls" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), JSONExtractFloat(data, 'g') FROM t_fuse_json WHERE JSONExtractInt(data, 'a') > 0"
is_fused "grouped projection" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY data"
is_fused "rollup" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY ROLLUP(JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'))"
is_fused "totals" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') WITH TOTALS"
is_fused "subquery of a table" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM (SELECT * FROM t_fuse_json)"
is_fused "many calls" "SELECT id${many_calls} FROM t_fuse_json"

echo "-- not rewritten"
is_fused "one call" "SELECT JSONExtractInt(data, 'a') FROM t_fuse_json"
is_fused "the same call twice" "SELECT JSONExtractInt(data, 'a'), JSONExtractInt(data, 'a') + 1 FROM t_fuse_json"
is_fused "one call of each column" "SELECT JSONExtractInt(data, 'a'), JSONExtractInt(other, 'a') FROM t_fuse_json"
is_fused "where" "SELECT id FROM t_fuse_json WHERE JSONExtractInt(data, 'a') > 0 AND JSONExtractString(data, 'b') = 'text'"
is_fused "prewhere" "SELECT id FROM t_fuse_json PREWHERE JSONExtractInt(data, 'a') > 0 AND JSONExtractString(data, 'b') = 'text'"
is_fused "constant document" "SELECT JSONExtractInt('{\"a\": 1, \"b\": 2}', 'a'), JSONExtractInt('{\"a\": 1, \"b\": 2}', 'b')"
is_fused "nested document" "SELECT JSONExtractInt(JSONExtractRaw(data, 'd'), 'e'), JSONExtractString(JSONExtractRaw(data, 'd'), 'f') FROM t_fuse_json"
is_fused "non-constant path" "SELECT JSONExtractInt(data, other), JSONExtractInt(data, 'a') FROM t_fuse_json"
is_fused "low cardinality result" "SELECT JSONExtract(data, 'a', 'LowCardinality(String)'), JSONExtract(data, 'b', 'LowCardinality(String)') FROM t_fuse_json"
is_fused "nullable column" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json_nullable"
is_fused "lambda" "SELECT arrayMap(x -> JSONExtractInt(x, 'a') + JSONExtractString(x, 'b'), [data]) FROM t_fuse_json"
is_fused "projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_projection GROUP BY b, a"
is_fused "remote" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM remote('127.0.0.{1,2}', currentDatabase(), t_fuse_json)"
is_fused "call in a lambda" "SELECT arrayMap(x -> x + JSONExtractInt(data, 'a'), [1]), JSONExtractString(data, 'b') FROM t_fuse_json GROUP BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')"
is_fused "interpolate" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b FROM values('j String', ('{\"a\": 1, \"b\": 2}')) ORDER BY a WITH FILL INTERPOLATE (b AS b + JSONExtractInt(j, 'a'))"
is_fused "shared where" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b') FROM t_fuse_json_index WHERE k = 25"
is_fused "shared prewhere" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b') FROM t_fuse_json_index PREWHERE k = 25"
is_fused "top n" "SELECT JSONExtract(data, 'c', 'Array(UInt8)') FROM t_fuse_json ORDER BY JSONExtractInt(data, 'a') LIMIT 1"
is_fused "window" "SELECT id, sum(JSONExtractInt(data, 'a')) OVER (PARTITION BY JSONExtractString(data, 'b')) FROM t_fuse_json"
is_fused "short-circuit if" "SELECT if(JSONHas(data, 'a'), JSONExtractInt(data, 'a'), JSONExtractInt(data, 'c', 1)) FROM t_fuse_json"
is_fused "short-circuit and" "SELECT JSONExtractInt(data, 'a') > 0 AND JSONExtractString(data, 'b') != '' FROM t_fuse_json"
is_fused "calls of where in projection" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json WHERE JSONExtractInt(data, 'a') > 0 AND JSONExtractString(data, 'b') != ''"
is_fused "qualify" "SELECT id, JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json QUALIFY row_number() OVER (ORDER BY id) < 8 AND a > -10"
is_fused "limit until" "SELECT JSONExtractInt(j, 'a') AS a, JSONExtractInt(j, 'b') AS b FROM values('j String', ('{\"a\": 1, \"b\": 2}'), ('{\"a\": 3, \"b\": 4}')) GROUP BY a, b ORDER BY a LIMIT UNTIL a >= 3"
is_fused "grouped top n" "SELECT JSONExtract(data, 'c', 'Array(UInt8)') FROM t_fuse_json GROUP BY data ORDER BY JSONExtractInt(data, 'a') LIMIT 1"
is_fused "grouped having" "SELECT JSONExtract(data, 'c', 'Array(UInt8)') FROM t_fuse_json GROUP BY data HAVING JSONExtractInt(data, 'a') = 1"
is_fused "rollup uses nulls" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY ROLLUP(JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')) SETTINGS group_by_use_nulls = 1"
is_fused "cube uses nulls" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY CUBE(JSONExtractInt(data, 'a'), JSONExtractString(data, 'b')) SETTINGS group_by_use_nulls = 1"
is_fused "totals uses nulls" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b'), count() FROM t_fuse_json GROUP BY JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') WITH TOTALS SETTINGS group_by_use_nulls = 1"
is_fused "view of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_projection_view GROUP BY b, a"
is_fused "subquery of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM (SELECT * FROM t_fuse_json_projection) GROUP BY b, a"
is_fused "materialized view of a table with a projection" "SELECT JSONExtractString(data, 'b') AS b, JSONExtractInt(data, 'a') AS a, count() FROM t_fuse_json_mv GROUP BY b, a"
is_fused "sorting key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractInt(data, 'b') AS b FROM t_fuse_json_sorting ORDER BY a, b"
is_fused "view of a table with a sorting key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractInt(data, 'b') AS b FROM t_fuse_json_sorting_view ORDER BY a, b"
is_fused "partition key" "SELECT JSONExtractInt(data, 'a') AS a, JSONExtractString(data, 'b') AS b FROM t_fuse_json_partition"
is_fused "merge" "SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM merge(currentDatabase(), '^t_fuse_json\$')"

echo "-- indexes"
index_granules "where" "SELECT id FROM t_fuse_json_index WHERE abs(JSONExtractInt(data, 'a')) = 25"
index_granules "shared where" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index WHERE k = 25"
index_granules "shared prewhere" "WITH abs(JSONExtractInt(data, 'a')) AS k SELECT k, JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index PREWHERE k = 25"
index_granules "other calls" "SELECT JSONExtractInt(data, 'b'), JSONExtractInt(data, 'c') FROM t_fuse_json_index WHERE abs(JSONExtractInt(data, 'a')) = 25"

echo "-- disabled"
plan=$($CLICKHOUSE_CLIENT --optimize_fuse_json_functions 0 -q "EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT JSONExtractInt(data, 'a'), JSONExtractString(data, 'b') FROM t_fuse_json")
if [[ "$plan" == *__JSONFused* ]]; then echo "fused"; else echo "not fused"; fi

$CLICKHOUSE_CLIENT -n <<'EOF'
DROP TABLE t_fuse_json_mv;
DROP TABLE t_fuse_json_view;
DROP TABLE t_fuse_json_projection_view;
DROP TABLE t_fuse_json_sorting_view;
DROP TABLE t_fuse_json_sorting;
DROP TABLE t_fuse_json_partition;
DROP TABLE t_fuse_json;
DROP TABLE t_fuse_json_nullable;
DROP TABLE t_fuse_json_projection;
DROP TABLE t_fuse_json_index;
EOF
