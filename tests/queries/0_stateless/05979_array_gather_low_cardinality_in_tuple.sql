-- Gather of arrays of arrays with `LowCardinality` inside a `Tuple`.

SET enable_lazy_columns_replication = 0, max_threads = 1, max_block_size = 1000000, query_plan_remove_redundant_sorting = 0;

DROP TABLE IF EXISTS t_array_gather_lc;
CREATE TABLE t_array_gather_lc (n UInt64, a Array(Array(Tuple(LowCardinality(String), UInt8))), r Array(UInt8)) ENGINE = Memory;

-- A single chunk.
INSERT INTO t_array_gather_lc
SELECT number, [arrayMap(x -> (toString((number + x) % 1000), toUInt8(x)), range(if(number = 0, 1, 3)))], if(number = 0, [1], [])
FROM numbers(20000);
SELECT n, a FROM t_array_gather_lc ARRAY JOIN r;
TRUNCATE TABLE t_array_gather_lc;

-- Several chunks and a row longer than a chunk.
INSERT INTO t_array_gather_lc
SELECT number,
    if(number = 5000, [arrayMap(x -> (toString(x % 777), toUInt8(x)), range(70000))],
        [arrayMap(x -> (toString((number + x) % 1000), toUInt8(x)), range(number % 3)), [(toString(number), 1)]]),
    range(number % 3)
FROM numbers(100000);
SELECT (SELECT sum(cityHash64(n, toString(a))) FROM t_array_gather_lc ARRAY JOIN r)
    = (SELECT sum(cityHash64(n, toString(a)) * length(r)) FROM t_array_gather_lc);
SELECT (SELECT sum(cityHash64(n, toString(a))) FROM (SELECT n, a FROM t_array_gather_lc ORDER BY cityHash64(n)))
    = (SELECT sum(cityHash64(n, toString(a))) FROM t_array_gather_lc);
SELECT n, length(a[1]), a[1][70000] FROM t_array_gather_lc ARRAY JOIN r WHERE n = 5000;

DROP TABLE t_array_gather_lc;
