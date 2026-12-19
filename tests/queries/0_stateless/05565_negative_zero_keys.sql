-- `-0.` is equal to `0.`, so the operations based on hashing have to treat them as the same key.

SELECT 'IN';
SELECT materialize(-0.) IN (0.), materialize(0.) IN (-0.), -0. IN (0.), materialize(-0.) NOT IN (0.);
SELECT materialize(-0.) IN (SELECT 0.), materialize(0.) IN (SELECT -0.);
SELECT materialize(toFloat32(-0.)) IN (toFloat32(0.)), materialize(toBFloat16(-0.)) IN (toBFloat16(0.));
SELECT materialize(toNullable(-0.)) IN (0.), materialize(toLowCardinality(-0.)) IN (0.);
SELECT materialize((-0., 1)) IN ((0., 1)), materialize([-0.]) IN ([0.]), materialize(map(-0., 1)) IN (map(0., 1));
SELECT materialize(-0.) IN (0., 1.), materialize(1.) IN (-0., 1.);
SELECT x IN (0.) FROM (SELECT arrayJoin([0., -0., 1., nan]) AS x);

SELECT 'GROUP BY';
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toFloat32(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toNullable(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toLowCardinality(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x, y FROM (SELECT arrayJoin([0., -0.]) AS x, 'a' AS y) GROUP BY x, y);
SELECT count() FROM (SELECT x FROM (SELECT [arrayJoin([0., -0.])] AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT (arrayJoin([0., -0.]), 1) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT number % 2 ? -0. : 0. AS x FROM numbers(100000)) GROUP BY x)
    SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 4, max_block_size = 1000;
-- NaN keys are grouped by their binary representation, as before.
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([nan, nan]) AS x) GROUP BY x);

SELECT 'DISTINCT';
SELECT count() FROM (SELECT DISTINCT x FROM (SELECT arrayJoin([0., -0.]) AS x));
SELECT count() FROM (SELECT DISTINCT x, y FROM (SELECT arrayJoin([0., -0.]) AS x, 'a' AS y));
SELECT count() FROM (SELECT DISTINCT x FROM (SELECT toNullable(arrayJoin([0., -0.])) AS x));

SELECT 'LIMIT BY';
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) LIMIT 1 BY x);

SELECT 'JOIN';
SELECT count() FROM (SELECT 0. AS x) AS a JOIN (SELECT -0. AS x) AS b USING (x) SETTINGS join_algorithm = 'hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'parallel_hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'grace_hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'full_sorting_merge';
SELECT count() FROM (SELECT toNullable(-0.) AS x, 1 AS y) AS a JOIN (SELECT 0. AS x, 1 AS y) AS b USING (x, y) SETTINGS join_algorithm = 'hash';

SELECT 'INTERSECT / EXCEPT';
SELECT count() FROM (SELECT 0. INTERSECT ALL SELECT -0.);
SELECT count() FROM (SELECT 0. EXCEPT ALL SELECT -0.);
SELECT count() FROM (SELECT 0. INTERSECT DISTINCT SELECT -0.) SETTINGS rewrite_intersect_except_distinct_to_join = 0;
SELECT count() FROM (SELECT 0. EXCEPT DISTINCT SELECT -0.) SETTINGS rewrite_intersect_except_distinct_to_join = 0;
SELECT count() FROM (SELECT arrayJoin([0., -0., 0.]) INTERSECT ALL SELECT arrayJoin([-0., -0.]));
SELECT count() FROM (SELECT arrayJoin([0., -0., 0.]) EXCEPT ALL SELECT arrayJoin([-0., -0.]));
SELECT count() FROM (SELECT materialize(0.) INTERSECT ALL SELECT if(number = 0, 1., -0.) FROM numbers(2)) SETTINGS max_block_size = 1;
SELECT count() FROM (SELECT toFloat32(0.) INTERSECT ALL SELECT toFloat32(-0.));
SELECT count() FROM (SELECT toBFloat16(0.) INTERSECT ALL SELECT toBFloat16(-0.));
SELECT count() FROM (SELECT toNullable(0.) INTERSECT ALL SELECT toNullable(-0.));
SELECT count() FROM (SELECT 0., 'a' INTERSECT ALL SELECT -0., 'a');
SELECT count() FROM (SELECT (0., 'a') INTERSECT ALL SELECT (-0., 'a'));
SELECT count() FROM (SELECT [0.] INTERSECT ALL SELECT [-0.]);
SELECT count() FROM (SELECT map('a', 0.) INTERSECT ALL SELECT map('a', -0.));
SELECT count() FROM (SELECT 0.::Variant(Float64, String) INTERSECT ALL SELECT (-0.)::Variant(Float64, String));
-- A row keeps its own value.
SELECT groupArray(1 / x) FROM (SELECT materialize(-0.) AS x INTERSECT ALL SELECT 0.);
SELECT groupArray(1 / x) FROM (SELECT arrayJoin([-0., 1.]) AS x EXCEPT ALL SELECT 0.);
DROP TABLE IF EXISTS t_negative_zero_set_l;
DROP TABLE IF EXISTS t_negative_zero_set_r;
CREATE TABLE t_negative_zero_set_l (a UInt8, x Float64) ENGINE = Memory;
CREATE TABLE t_negative_zero_set_r (a UInt8, x Float64) ENGINE = Memory;
INSERT INTO t_negative_zero_set_l VALUES (1, -0.);
INSERT INTO t_negative_zero_set_r VALUES (1, 0.);
-- A filter that tells the zeros apart is not pushed into the branches; a filter on another column still is.
SELECT count() FROM (SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0) SETTINGS query_plan_filter_push_down = 1;
SELECT count() FROM (SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l INTERSECT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0) SETTINGS query_plan_filter_push_down = 1;
SELECT countIf(explain LIKE 'Filter%') FROM (EXPLAIN SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0 SETTINGS query_plan_filter_push_down = 1);
SELECT countIf(explain LIKE 'Filter%') FROM (EXPLAIN SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE a = 1 SETTINGS query_plan_filter_push_down = 1);
DROP TABLE t_negative_zero_set_l;
DROP TABLE t_negative_zero_set_r;

-- The query found by SQLancer: the projection and the filter have to agree.
SELECT 'SQLancer';
DROP TABLE IF EXISTS t_negative_zero_keys;
CREATE TABLE t_negative_zero_keys (c0 Int32, c2 Int32) ENGINE = MergeTree ORDER BY c0;
INSERT INTO t_negative_zero_keys VALUES (1, 0), (2, -1537351038), (3, 608612285), (4, -843134361);
SELECT count() FROM t_negative_zero_keys WHERE (atan(false) / c2) NOT IN (log10(1));
SELECT sum((atan(false) / c2) NOT IN (log10(1))) FROM t_negative_zero_keys;
DROP TABLE t_negative_zero_keys;

SELECT 'Aggregate functions of the keys';
SET optimize_aggregators_of_group_by_keys = 1;
SELECT x, min(1 / x), max(reinterpretAsUInt64(x)) FROM (SELECT arrayJoin([0., -0.]) AS x) GROUP BY x;
SELECT x, any(x), min(x), max(x), anyLast(x), 1 / any(x) FROM (SELECT arrayJoin([-0., -0.]) AS x) GROUP BY x;
SELECT any(1 / x), quantileExact(1 / x), groupBitOr(reinterpretAsUInt64(x)) FROM (SELECT arrayJoin([-0., -0.]) AS x) GROUP BY x;
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) GROUP BY x HAVING min(1 / x) > 0);
SELECT min(1 / x) FROM (SELECT toFloat32(arrayJoin([0., -0.])) AS x) GROUP BY x;
SELECT min(1 / x) FROM (SELECT toBFloat16(arrayJoin([0., -0.])) AS x) GROUP BY x;
SELECT min(1 / assumeNotNull(x)) FROM (SELECT toNullable(arrayJoin([0., -0.])) AS x) GROUP BY x;
SELECT min(1 / t.1) FROM (SELECT tuple(arrayJoin([0., -0.])) AS t) GROUP BY t;
SELECT min(1 / a[1]) FROM (SELECT [arrayJoin([0., -0.])] AS a) GROUP BY a;
SELECT max(reinterpretAsUInt64(variantElement(v, 'Float64'))) FROM (SELECT arrayJoin([0., -0.])::Variant(Float64, String) AS v) GROUP BY v SETTINGS allow_suspicious_types_in_group_by = 1;
SELECT k, x, min(1 / x) FROM (SELECT 1 AS k, arrayJoin([0., -0.]) AS x) GROUP BY k, x;
DROP TABLE IF EXISTS t_negative_zero_aggregates;
CREATE TABLE t_negative_zero_aggregates (x Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_negative_zero_aggregates VALUES (0.);
INSERT INTO t_negative_zero_aggregates VALUES (-0.);
SELECT x, min(1 / x), max(reinterpretAsUInt64(x)) FROM t_negative_zero_aggregates GROUP BY x;
DROP TABLE t_negative_zero_aggregates;
-- The aggregate stays for a floating point key, and is still removed for an integer key.
SELECT countIf(explain ILIKE '%function_name: min%') FROM (EXPLAIN QUERY TREE SELECT min(x + 1) FROM (SELECT toFloat64(number) AS x FROM numbers(3)) GROUP BY x);
SELECT countIf(explain ILIKE '%function_name: min%') FROM (EXPLAIN QUERY TREE SELECT min(x + 1) FROM (SELECT number AS x FROM numbers(3)) GROUP BY x);
