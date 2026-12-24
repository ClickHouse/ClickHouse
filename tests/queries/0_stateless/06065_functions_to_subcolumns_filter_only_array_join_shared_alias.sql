-- https://github.com/ClickHouse/ClickHouse/issues/138341
SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_map;
DROP TABLE IF EXISTS t_map_bucketed;
DROP TABLE IF EXISTS t_tuple;

CREATE TABLE t_map (c1 UInt32, c2 Map(String, Float64)) ENGINE = MergeTree ORDER BY c1
SETTINGS map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';
INSERT INTO t_map SELECT number, map('a', toFloat64(number % 10), 'b-1', 1.0, 'f', 5.0) FROM numbers(1000);

CREATE TABLE t_map_bucketed (c1 UInt32, c2 Map(String, Float64)) ENGINE = MergeTree ORDER BY c1
SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_buckets_strategy = 'constant', max_buckets_in_map = 4, map_buckets_min_avg_size = 0;
INSERT INTO t_map_bucketed SELECT number, map('a', toFloat64(number % 10), 'b-1', 1.0, 'f', 5.0) FROM numbers(1000);

CREATE TABLE t_tuple (id UInt32, t Tuple(a UInt32, arr Array(String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tuple SELECT number, (number % 3, ['x', 'y-1', 'z']) FROM numbers(1000);

SELECT '-- arrayJoin alias filtered in WHERE';
SELECT arrayJoin(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k;
SELECT arrayJoin(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k SETTINGS enable_identifier_resolve_cache = 0;
SELECT arrayJoin(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k SETTINGS compatibility = '25.12';
SELECT arrayJoin(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- the unnest spelling of arrayJoin';
SELECT unnest(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k SETTINGS normalize_function_names = 0;
SELECT unnest(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE k NOT LIKE '%-1' GROUP BY k ORDER BY k SETTINGS normalize_function_names = 0, enable_identifier_resolve_cache = 0;

SELECT '-- the same arrayJoin written again in WHERE';
SELECT arrayJoin(mapKeys(c2)) AS k, count() AS n, avg(c2[k]) AS v1 FROM t_map WHERE arrayJoin(mapKeys(c2)) NOT LIKE '%-1' GROUP BY k ORDER BY k;

SELECT '-- without GROUP BY';
SELECT arrayJoin(mapKeys(c2)) AS k, c2[k] FROM t_map WHERE k NOT LIKE '%-1' ORDER BY c1, k LIMIT 6;
SELECT arrayJoin(mapKeys(c2)) AS k, c2[k] FROM t_map WHERE k NOT LIKE '%-1' ORDER BY c1, k LIMIT 6 SETTINGS enable_identifier_resolve_cache = 0;
SELECT arrayJoin(mapKeys(c2)) AS k, c2[k] FROM t_map WHERE k NOT LIKE '%-1' ORDER BY c1, k LIMIT 6 SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- arrayJoin over mapValues';
SELECT arrayJoin(mapValues(c2)) AS v, count() AS n, max(toString(c2)) FROM t_map WHERE v > 1 GROUP BY v ORDER BY v;
SELECT arrayJoin(mapValues(c2)) AS v, count() AS n, max(toString(c2)) FROM t_map WHERE v > 1 GROUP BY v ORDER BY v SETTINGS enable_identifier_resolve_cache = 0;
SELECT arrayJoin(mapValues(c2)) AS v, count() AS n, max(toString(c2)) FROM t_map WHERE v > 1 GROUP BY v ORDER BY v SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- arrayJoin over a tuple element';
SELECT arrayJoin(tupleElement(t, 'arr')) AS x, count() AS n, max(toString(t)) FROM t_tuple WHERE x NOT LIKE '%-1' GROUP BY x ORDER BY x;
SELECT arrayJoin(tupleElement(t, 'arr')) AS x, count() AS n, max(toString(t)) FROM t_tuple WHERE x NOT LIKE '%-1' GROUP BY x ORDER BY x SETTINGS enable_identifier_resolve_cache = 0;
SELECT arrayJoin(tupleElement(t, 'arr')) AS x, count() AS n, max(toString(t)) FROM t_tuple WHERE x NOT LIKE '%-1' GROUP BY x ORDER BY x SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- a non-deterministic function over the rewritten use';
SELECT countIf(k LIKE '%-1'), count() > 0, max(length(toString(c2))) > 0 FROM t_map WHERE (arrayRandomSample(mapKeys(c2), 1)[1] AS k) NOT LIKE '%-1';
SELECT countIf(k LIKE '%-1'), count() > 0 FROM (SELECT arrayRandomSample(mapKeys(c2), 1)[1] AS k, c2 FROM t_map WHERE k NOT LIKE '%-1') WHERE notEmpty(toString(c2));
SELECT countIf(k LIKE '%-1'), count() > 0 FROM (SELECT arrayRandomSample(mapKeys(c2), 1)[1] AS k, c2 FROM t_map WHERE k NOT LIKE '%-1') WHERE notEmpty(toString(c2)) SETTINGS enable_identifier_resolve_cache = 0;
SELECT countIf(r != 0), count() > 0, max(length(toString(t))) > 0 FROM t_tuple WHERE (rand(tupleElement(t, 'a')) % 2 AS r) = 0;
SELECT countIf(NOT has(a, 1)), count() > 0 FROM (SELECT arrayMap(x -> rand(cityHash64(x)) % 2, mapKeys(c2)) AS a, c2 FROM t_map WHERE has(a, 1)) WHERE notEmpty(toString(c2));
SELECT countIf(NOT e), count() > 0 FROM (SELECT arrayExists(x -> mapContainsKey(c2, x) AND rand(cityHash64(x)) % 2 = 0, ['a', 'f', 'b-1']) AS e, c2 FROM t_map WHERE e) WHERE notEmpty(toString(c2));

SELECT '-- an alias over a subcolumn function shared by WHERE and GROUP BY';
SELECT tupleElement(t, 'a') + 1 AS x, count() AS n, max(toString(t)) FROM t_tuple WHERE x > 1 GROUP BY x ORDER BY x;
SELECT tupleElement(t, 'a') + 1 AS x, count() AS n, max(toString(t)) FROM t_tuple WHERE x > 1 GROUP BY x ORDER BY x SETTINGS optimize_functions_to_subcolumns = 0;
SELECT length(mapKeys(c2)) AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x > 0 GROUP BY x ORDER BY x;
SELECT length(mapKeys(c2)) AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x > 0 GROUP BY x HAVING x > 0 ORDER BY x;
SELECT length(mapKeys(c2)) AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x > 0 GROUP BY x HAVING x > 0 ORDER BY x SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- a shared alias that the rewrite changes in place';
SELECT mapContainsKey(c2, 'a') AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x GROUP BY x;
SELECT has(c2, 'a') AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x GROUP BY x;
SELECT mapContainsKey(c2, 'a') AS x, count() AS n, max(toString(c2)) FROM t_map WHERE x GROUP BY x SETTINGS optimize_functions_to_subcolumns = 0;
SELECT count() FROM (SELECT c2, mapContainsKey(c2, 'a') AS x, count() FROM t_map WHERE x GROUP BY c2 HAVING x);
SELECT count() FROM (SELECT c2, mapContainsKey(c2, 'a') AS x, count() FROM t_map WHERE x GROUP BY c2 HAVING x) SETTINGS optimize_functions_to_subcolumns = 0;
SELECT count() FROM (SELECT t_map.c2 AS m, mapContainsKey(c2, 'a') AS x, count() FROM t_map WHERE x GROUP BY m HAVING x);
SELECT count() FROM (SELECT t_map.c2 AS m, mapContainsKey(c2, 'a') AS x, count() FROM t_map WHERE x GROUP BY m HAVING x) SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- an alias shared by WHERE and ORDER BY';
SELECT tupleElement(t, 'a') AS x, toString(t) FROM t_tuple WHERE x = 1 ORDER BY x, id LIMIT 2;
SELECT tupleElement(t, 'a') AS x, toString(t) FROM t_tuple WHERE x = 1 ORDER BY x, id LIMIT 2 SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- a subquery inside a copied WHERE';
SELECT countIf(NOT f), count() > 0 FROM (SELECT c1 IN (SELECT id FROM t_tuple WHERE tupleElement(t, 'a') = 1 AND rand(id) % 2 = 0) AS f, c2 FROM t_map WHERE f AND mapContainsKey(c2, 'a')) WHERE notEmpty(toString(c2)) SETTINGS enable_identifier_resolve_cache = 1;

SELECT '-- a key subcolumn of a bucketed Map';
SELECT arrayJoin([c2['a'], c2['f']]) AS x, count() AS n, max(toString(c2)) FROM t_map_bucketed WHERE x > 4.5 GROUP BY x ORDER BY x;
SELECT arrayJoin([c2['a'], c2['f']]) AS x, count() AS n, max(toString(c2)) FROM t_map_bucketed WHERE x > 4.5 GROUP BY x ORDER BY x SETTINGS enable_identifier_resolve_cache = 0;
SELECT arrayJoin([c2['a'], c2['f']]) AS x, count() AS n, max(toString(c2)) FROM t_map_bucketed WHERE x > 4.5 GROUP BY x ORDER BY x SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- the WHERE-only rewrite still applies';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT c1, c2 FROM t_map WHERE has(mapKeys(c2), 'a')) WHERE explain LIKE '%column_name: c2.keys%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT count(), max(toString(t)) FROM t_tuple WHERE tupleElement(t, 'a') = 1) WHERE explain LIKE '%column_name: t.a,%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT tupleElement(t, 'a') AS x, t FROM t_tuple WHERE x = 1) WHERE explain LIKE '%column_name: t.a,%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT tupleElement(t, 'a') AS x, t FROM t_tuple WHERE x = 1 ORDER BY x) WHERE explain LIKE '%column_name: t.a,%' SETTINGS enable_identifier_resolve_cache = 1;
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT tupleElement(t, 'a') + 1 AS x, count(), max(toString(t)) FROM t_tuple WHERE x > 1 GROUP BY x) WHERE explain LIKE '%column_name: t.a,%' SETTINGS enable_identifier_resolve_cache = 1;
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT c2 FROM t_map WHERE mapContainsKey(c2, 'a') AND c1 IN (SELECT id FROM t_tuple WHERE tupleElement(t, 'a') = 1)) WHERE explain LIKE '%column_name: t.a,%' SETTINGS enable_identifier_resolve_cache = 1;
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT c1, toString(c2) FROM t_map_bucketed WHERE c2['a'] > 4.5) WHERE explain LIKE '%column_name: c2.key_a,%';
SELECT count(), max(toString(t)) FROM t_tuple WHERE tupleElement(t, 'a') = 1;

DROP TABLE t_map;
DROP TABLE t_map_bucketed;
DROP TABLE t_tuple;
