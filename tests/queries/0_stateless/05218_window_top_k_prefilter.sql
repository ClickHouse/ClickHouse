-- The prefilter's pruning is per chunk, so the stream count and the block size decide WHICH rows it
-- forwards; every assertion here is on the RESULT, which must not depend on either. Neither is pinned,
-- so the runner's own parallelism exercises that.
-- The hint is not serialized, so a serialized plan never runs the prefilter and every "fires" line would
-- read 0 (the Stress job passes serialize_query_plan=1 to the client).
SET serialize_query_plan = 0;
-- Randomized over [0,1,10,100,1000,100000]; the pass declines a bound above it.
SET query_plan_max_limit_for_top_k_optimization = 100000;
-- The pass declines when either is set, and the test profile of every functional job sets both to 10G
-- (tests/config/users.d/limits.yaml); case 16 sets them per query, which is what covers that decline.
SET max_rows_to_sort = 0;
SET max_bytes_to_sort = 0;

DROP TABLE IF EXISTS t_wtkp;
CREATE TABLE t_wtkp (p UInt8, o UInt8) ENGINE = Memory;
-- p=1: a tie block that ENDS exactly at the bound 3 (three 8s at rank 3) - all three must come back.
-- p=2: a tie block that STARTS at the bound 3.
-- p=3: a tie block that starts at 4, one past the bound - all three must be dropped.
INSERT INTO t_wtkp VALUES (1,10),(1,9),(1,8),(1,8),(1,8),(1,7),(2,10),(2,9),(2,7),(2,7),(3,10),(3,9),(3,8),(3,6),(3,6),(3,6);

SELECT '-- 1,2 ties at and past the bound';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 ORDER BY p, o, rk;
SELECT '-- fires';
SELECT count() FROM (EXPLAIN actions=1 SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';

SELECT '-- 3 equals, strict less and the mirrored form';
SELECT arraySort(groupArray(o)) FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp WHERE p = 1) WHERE rk = 1;
SELECT arraySort(groupArray(o)) FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp WHERE p = 1) WHERE rk < 4;
SELECT arraySort(groupArray(o)) FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp WHERE p = 1) WHERE 4 >= rk;

SELECT '-- 4 row_number dedup idiom, and 5 the smallest of two bounds';
SELECT p, o FROM (SELECT p, o, row_number() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM t_wtkp) WHERE rn <= 1 ORDER BY p;
SELECT p, count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk, row_number() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM t_wtkp) WHERE rk <= 5 AND rn <= 2 GROUP BY p ORDER BY p;

SELECT '-- 3b/4b/5b the plan really carries each bound form, with the bound it computed';
-- `extract` returns the first capture group, so the comparison is on the whole number: an unanchored
-- `ILIKE '%prefilter 1%'` also matches a bound of `10`.
SELECT '3b rk = 1', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk = 1) WHERE extract(explain, 'Window top-K prefilter ([0-9]+)') = '1';
SELECT '3c rk < 4', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk < 4) WHERE extract(explain, 'Window top-K prefilter ([0-9]+)') = '3';
SELECT '3d 4 >= rk', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE 4 >= rk) WHERE extract(explain, 'Window top-K prefilter ([0-9]+)') = '4';
SELECT '4b row_number() <= 1', count() FROM (EXPLAIN actions=1 SELECT p, rn FROM (SELECT p, o, row_number() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM t_wtkp) WHERE rn <= 1) WHERE extract(explain, 'Window top-K prefilter ([0-9]+)') = '1';
-- `optimize_redundant_comparisons` would fold the three bounds into `rk <= 2` before the plan is built.
SELECT '5b the smallest of three bounds', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 5 AND rk <= 2 AND rk <= 7 SETTINGS optimize_redundant_comparisons = 0) WHERE extract(explain, 'Window top-K prefilter ([0-9]+)') = '2';

SELECT '-- no PARTITION BY: the whole input is one partition';
SELECT o FROM (SELECT o, rank() OVER (ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 2 ORDER BY o;

SELECT '-- 9,10 NULL partition and order keys, NULLS FIRST and NULLS LAST';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC NULLS LAST) AS rk FROM (SELECT number % 3 = 2 ? NULL : number % 3 AS p, number % 4 = 3 ? NULL : number AS o FROM numbers(24)) ) WHERE rk <= 2 ORDER BY p, o, rk;
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o ASC NULLS FIRST) AS rk FROM (SELECT number % 3 = 2 ? NULL : number % 3 AS p, number % 4 = 3 ? NULL : number AS o FROM numbers(24)) ) WHERE rk <= 2 ORDER BY p, o, rk;
SELECT '-- WITH ROLLUP, reproducing the NULL group of TPC-DS query_67';
SELECT cat, sumsales, rk FROM (SELECT cat, sumsales, rank() OVER (PARTITION BY cat ORDER BY sumsales DESC) AS rk FROM (SELECT number % 3 AS cat, number AS sub, sum(number) AS sumsales FROM numbers(30) GROUP BY cat, sub WITH ROLLUP)) WHERE rk <= 2 ORDER BY cat, sumsales, rk SETTINGS group_by_use_nulls = 1;

SELECT '-- 11 LowCardinality partition key, LowCardinality(Nullable) order key';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT toLowCardinality(toString(number % 3)) AS p, CAST(number % 5 = 4 ? NULL : toString(number), 'LowCardinality(Nullable(String))') AS o FROM numbers(20))) WHERE rk <= 2 ORDER BY p, o, rk;

SELECT '-- 12 float keys: -0.0 vs 0.0 compare equal but hash differently, NaN, all-NaN partition, Const';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM VALUES('p Float64, o Float64', (0.0, 1), (-0.0, 2), (0.0, 3), (-0.0, 4), (nan, 5), (nan, nan), (1.0, nan), (1.0, 7))) WHERE rk <= 2 ORDER BY p, o, rk;
SELECT count(), sum(rk) FROM (SELECT rank() OVER (PARTITION BY 1 ORDER BY number DESC) AS rk FROM numbers(20)) WHERE rk <= 3;
SELECT '-- Sparse serialization';
DROP TABLE IF EXISTS t_wtkp_sparse;
CREATE TABLE t_wtkp_sparse (p UInt8, o UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0.0;
INSERT INTO t_wtkp_sparse SELECT number % 2, if(number % 5 = 0, number, 0) FROM numbers(40);
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_sparse) WHERE rk <= 2 ORDER BY p, o, rk;

SELECT '-- 26 String partition key and Array order key';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT toString(number % 3) AS p, [number % 4, number] AS o FROM numbers(15))) WHERE rk <= 2 ORDER BY p, o, rk;

SELECT '-- 29 chunk boundaries: a tie block straddling a chunk edge must not lose rows';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 ORDER BY p, o, rk SETTINGS max_block_size = 2;
SELECT p, count(), sum(rk) FROM (SELECT number % 7 AS p, rank() OVER (PARTITION BY number % 7 ORDER BY number % 11 DESC) AS rk FROM numbers(300)) WHERE rk <= 4 GROUP BY p ORDER BY p SETTINGS max_block_size = 8;

DROP TABLE IF EXISTS t_wtkp_ms;
-- `ReadFromMemoryStorage` clamps the stream count by the number of stored blocks, so a table filled by one
-- INSERT runs one stream whatever `max_threads` says. Four INSERTs, holding the same 16 rows as `t_wtkp` in
-- the same order, so the reference block below is the one a single stream produces.
CREATE TABLE t_wtkp_ms (p UInt8, o UInt8) ENGINE = Memory;
INSERT INTO t_wtkp_ms VALUES (1,10),(1,9),(1,8),(1,8);
INSERT INTO t_wtkp_ms VALUES (1,8),(1,7),(2,10),(2,9);
INSERT INTO t_wtkp_ms VALUES (2,7),(2,7),(3,10),(3,9);
INSERT INTO t_wtkp_ms VALUES (3,8),(3,6),(3,6),(3,6);
SELECT '-- 23 several streams: one partition split across streams';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_ms) WHERE rk <= 3 ORDER BY p, o, rk
SETTINGS max_threads = 4, max_block_size = 2, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_streams';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '23b more than one prefilter instance', count() > 1 FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_streams' AND type = 'QueryFinish'
);

SELECT '-- 22 MergeTree whose PARTITION BY matches the window, so the per-partition window fires too';
DROP TABLE IF EXISTS t_wtkp_mt;
CREATE TABLE t_wtkp_mt (p UInt8, o UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY o;
INSERT INTO t_wtkp_mt SELECT number % 4, number FROM numbers(200);
SELECT p, count(), sum(rk) FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_mt) WHERE rk <= 3 GROUP BY p ORDER BY p;
SELECT '-- fires';
SELECT count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_mt) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';

SELECT '-- 25 idempotence: a plan optimized more than once carries exactly one hint';
DROP TABLE IF EXISTS t_wtkp_merge;
CREATE TABLE t_wtkp_merge (p UInt8, o UInt8) ENGINE = Merge(currentDatabase(), '^t_wtkp$');
SELECT count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_merge) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_merge) WHERE rk <= 3 ORDER BY p, o, rk;

SELECT '-- 27 a bounded window subplan used as an IN set returns the same rows';
SELECT count() FROM t_wtkp WHERE o IN (SELECT o FROM (SELECT o, rank() OVER (ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 2);

SELECT '-- (C) still optimized: now() is constant within the query and folded before the filter is built';
SELECT count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND now() > toDateTime('2000-01-01')) WHERE explain ILIKE '%Window top-K prefilter%';

SELECT '-- a conjunct on the PARTITION BY columns beside the bound is computed by the filter too,';
SELECT '-- so the prefilter declines: correct, only slower';
SELECT count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND p < 100) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND p < 100 ORDER BY p, o, rk;

SELECT '-- (B) the pass must DECLINE below: every count is 0';
SELECT '6 dense_rank', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, dense_rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '7 sibling aggregate', count() FROM (EXPLAIN actions=1 SELECT p, rk, s FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk, sum(o) OVER (PARTITION BY p ORDER BY o DESC) AS s FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '8 non-default frame', count() FROM (EXPLAIN actions=1 SELECT p, c FROM (SELECT p, count() OVER (PARTITION BY p ORDER BY o DESC ROWS UNBOUNDED PRECEDING) AS c FROM t_wtkp) WHERE c <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '8b rank with a non-default frame', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '13 stacked windows', count() FROM (EXPLAIN actions=1 SELECT p, rk, rk2 FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk, rank() OVER (PARTITION BY o ORDER BY p DESC) AS rk2 FROM t_wtkp) WHERE rk2 <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '17 rowNumberInAllBlocks', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND rowNumberInAllBlocks() < 5) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '18 rowNumberInBlock', count() FROM (EXPLAIN actions=1 SELECT p, rn FROM (SELECT p, row_number() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM t_wtkp) WHERE rn <= 3 AND rowNumberInBlock() < 5) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '-- 19b with expression merging off, six Expression steps separate the filter from the window and';
SELECT '--     one of them computes rowNumberInAllBlocks(): the window must be the DIRECT child';
SELECT '19b not the direct child', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rk, rowNumberInAllBlocks() AS n FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp)) WHERE rk <= 3 AND n < 5 SETTINGS query_plan_merge_expressions = 0) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, rk, n FROM (SELECT p, rk, rowNumberInAllBlocks() AS n FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp)) WHERE rk <= 3 AND n < 5 ORDER BY p, rk, n SETTINGS query_plan_merge_expressions = 0;
SELECT '19 computing step between', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rk, rowNumberInAllBlocks() AS n FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp)) WHERE rk <= 3 AND n < 5) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '20 lambda body, rand, sleepEachRow', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND arrayExists(x -> ((x + rowNumberInAllBlocks()) < 5), [0])) WHERE explain ILIKE '%Window top-K prefilter%';
-- `arrayExists` is not the bound, so the filter is refused whatever the lambda body does.
SELECT '20b deterministic lambda body', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND arrayExists(x -> (x + o) < 1000, [1, 2])) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND arrayExists(x -> (x + o) < 1000, [1, 2]) ORDER BY p, o, rk;
-- `o + 1` is merged into the filter step, so the filter computes something other than the bound and is
-- refused. The rows must be the same as without it.
SELECT '20c a conjunct computing o + 1', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, o, o + 1 AS x, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND x > 0) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, o + 1 AS x, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND x > 0 ORDER BY p, o, rk;
SELECT '20 rand', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND rand() > 0) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '20 sleepEachRow', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 AND sleepEachRow(0) = 0) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '24 bound above the limit', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%' SETTINGS query_plan_max_limit_for_top_k_optimization = 2;
-- The configurable limit is off in both, so the hard cap is the only thing deciding, and the two bounds are
-- one apart across it: neither can go vacuous without the other failing.
SELECT '24b bound one past the hard cap', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 100001) WHERE explain ILIKE '%Window top-K prefilter%' SETTINGS query_plan_max_limit_for_top_k_optimization = 0;
SELECT '24c bound exactly at the hard cap', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 100000) WHERE explain ILIKE '%Window top-K prefilter%' SETTINGS query_plan_max_limit_for_top_k_optimization = 0;
SELECT '30 a throwing conjunct beside the bound', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE throwIf(rk > 1) = 0 AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '31 the setting itself declines', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 SETTINGS query_plan_window_top_k_prefilter = 0) WHERE explain ILIKE '%Window top-K prefilter%';
-- The positive control is cell 1's `-- fires` line, which asserts 1 for this query without the setting.
SELECT '31b a serialized plan declines', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 SETTINGS serialize_query_plan = 1) WHERE explain ILIKE '%Window top-K prefilter%';

SELECT '-- 30b the rows the prefilter would drop are the ones `throwIf` throws on, so the exception';
SELECT '--     the query raises today must survive the optimization';
-- Short-circuit evaluation of `AND` skips `throwIf` on the rows `rk <= 1` rejects, so the query raises only without it.
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE throwIf(rk > 1) = 0 AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 0, short_circuit_function_evaluation = 'disable'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE throwIf(rk > 1) = 0 AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 1, short_circuit_function_evaluation = 'disable'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT '-- 33 a conjunct the filter evaluates on a row the prefilter would remove keeps alive the';
SELECT '--     exception that row raises, because a filter that computes anything but the bound is';
SELECT '--     refused. `IPv4StringToNum` is the cheap-and-still-throwing case.';
DROP TABLE IF EXISTS t_wtkp_ip;
CREATE TABLE t_wtkp_ip (p UInt8, o UInt8, s String) ENGINE = Memory;
-- The middle row is the one the prefilter would remove at `rk <= 1`, and it holds the only unparseable
-- value. A filter evaluates its conjuncts in order, each one only on the rows the previous one kept, so
-- the throwing conjunct comes FIRST: placed after `rk <= 1` it would never see that row anyway.
INSERT INTO t_wtkp_ip VALUES (1,10,'1.2.3.4'),(1,9,'not-an-ip'),(1,8,'5.6.7.8');
-- `cast_ipv4_ipv6_default_on_conversion_error` is read in the function's constructor and returns a default
-- instead of throwing, which would make all three statements vacuous. The runner does not randomize it.
SELECT '33 a cheap throwing conjunct beside the bound', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, s, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_ip) WHERE IPv4StringToNum(s) > 0 AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%' SETTINGS cast_ipv4_ipv6_default_on_conversion_error = 0;
SELECT count() FROM (SELECT p, s, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_ip) WHERE IPv4StringToNum(s) > 0 AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 0, cast_ipv4_ipv6_default_on_conversion_error = 0; -- { serverError CANNOT_PARSE_IPV4 }
SELECT count() FROM (SELECT p, s, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_ip) WHERE IPv4StringToNum(s) > 0 AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 1, cast_ipv4_ipv6_default_on_conversion_error = 0; -- { serverError CANNOT_PARSE_IPV4 }

SELECT '-- 34 the same for a comparison whose result is resolved per row inside a composite type:';
SELECT '--     refused, so the `NO_COMMON_TYPE` a removed row raises still fires.';
DROP TABLE IF EXISTS t_wtkp_var;
CREATE TABLE t_wtkp_var (p UInt8, o UInt8, v Tuple(Variant(String, UInt8))) ENGINE = Memory;
-- The middle row is the one the prefilter would remove at `rk <= 1`, and it holds the only variant with no
-- common type with the constant's, so the exception exists only while removed rows are still compared. The
-- throwing conjunct comes FIRST, for the same reason as in 33.
INSERT INTO t_wtkp_var VALUES (1,10,tuple(1::Variant(String, UInt8))),(1,9,tuple('a'::Variant(String, UInt8))),(1,8,tuple(2::Variant(String, UInt8)));
-- `variant_throw_on_type_mismatch = 0` returns NULL instead of throwing, which would make all three
-- statements vacuous. It already defaults to 1 and the runner does not randomize it.
SELECT '34 a composite comparison resolved per row', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_var) WHERE v = tuple(1::Variant(String, UInt8)) AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%' SETTINGS variant_throw_on_type_mismatch = 1;
SELECT count() FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_var) WHERE v = tuple(1::Variant(String, UInt8)) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 0, variant_throw_on_type_mismatch = 1; -- { serverError NO_COMMON_TYPE }
SELECT count() FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_var) WHERE v = tuple(1::Variant(String, UInt8)) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 1, variant_throw_on_type_mismatch = 1; -- { serverError NO_COMMON_TYPE }

SELECT '-- 34b `not` over a `Dynamic` or `Variant` argument is resolved per row: refused, so the error a';
SELECT '--     removed row raises still fires. Over a `Nullable` number it is admitted.';
DROP TABLE IF EXISTS t_wtkp_dyn;
CREATE TABLE t_wtkp_dyn (p UInt8, o UInt8, d Dynamic, v Variant(String, UInt8), n Nullable(UInt8)) ENGINE = Memory;
-- The middle row is the one the prefilter would remove at `rk <= 1`, and it holds the only String.
INSERT INTO t_wtkp_dyn VALUES (1,10,0,0::UInt8,0),(1,9,'a','a',0),(1,8,0,0::UInt8,0);
SELECT '34b not over Dynamic', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, d, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(d) AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '34b not over Variant', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(v) AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '34b not over Nullable fires', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, n, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(n) AND rk <= 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT count() FROM (SELECT p, d, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(d) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 0, short_circuit_function_evaluation = 'disable', dynamic_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM (SELECT p, d, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(d) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 1, short_circuit_function_evaluation = 'disable', dynamic_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(v) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 0, short_circuit_function_evaluation = 'disable', variant_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM (SELECT p, v, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp_dyn) WHERE not(v) AND rk <= 1 SETTINGS query_plan_window_top_k_prefilter = 1, short_circuit_function_evaluation = 'disable', variant_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- 21 an ARRAY JOIN above the window: filter push-down moves the WHERE below it, so the';
SELECT '--    prefilter is admitted and the expanded rows must be unchanged';
SELECT p, rk, a FROM (SELECT p, rk, a FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk, [1, 2] AS arr FROM t_wtkp) ARRAY JOIN arr AS a) WHERE rk <= 3 ORDER BY p, rk, a;

SELECT '-- 15b WITH FILL inside the window ORDER BY: declines';
SELECT '15b with fill', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC WITH FILL) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o DESC WITH FILL) AS rk FROM t_wtkp) WHERE rk <= 3 ORDER BY p, o, rk;

SELECT '-- 16 both sort size limits count the rows that reach the sort, so the pass declines and the error';
SELECT '--     stays. The window ORDER BY ascends with the input, the shape where pruning does bite, and 16e';
SELECT '--     measures on the same query that what the prefilter forwards is under both limits while the';
SELECT '--     raw input is over them: that is what makes these four errors statements about the decline.';
SELECT count() FROM (SELECT rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 SETTINGS max_threads = 1, max_block_size = 8192, max_rows_to_sort = 1000, query_plan_window_top_k_prefilter = 0; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT count() FROM (SELECT rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 SETTINGS max_threads = 1, max_block_size = 8192, max_rows_to_sort = 1000, query_plan_window_top_k_prefilter = 1; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT count() FROM (SELECT rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_to_sort = 10000, query_plan_window_top_k_prefilter = 0; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT count() FROM (SELECT rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_to_sort = 10000, query_plan_window_top_k_prefilter = 1; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT count() FROM (SELECT rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3
SETTINGS max_threads = 1, max_block_size = 8192, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_sort_limits' FORMAT Null;
SYSTEM FLUSH LOGS query_log, processors_profile_log;
-- The transform sits directly below the partial sort the limits are checked on, so its input is what that
-- check counts when the pass declines, and its output is what the check would count if it did not.
SELECT '16e both limits sit between what the prefilter forwards and the raw input',
    sum(input_rows) = 20000 AND sum(input_bytes) > 10000 AND sum(output_rows) < 1000 AND sum(output_bytes) < 10000
FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_sort_limits' AND type = 'QueryFinish'
);

SELECT '-- the pipeline really carries the transform';
SELECT count() FROM (EXPLAIN PIPELINE SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%WindowTopKPrefilterTransform%';

SELECT '-- 32 the transform really drops rows, it does not just carry them. The chunk size and the stream';
SELECT '--     count decide how much is dropped, so both are pinned on this cell alone, and `o` descends so';
SELECT '--     that each partition meets its three best rows first and every later row of the chunk is';
SELECT '--     droppable (ascending `o` under a DESC window is the shape where nothing can be dropped).';
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT number % 4 AS p, 20000 - number AS o FROM numbers(20000))) WHERE rk <= 3
SETTINGS max_threads = 1, max_block_size = 8192, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_pruning' FORMAT Null;
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '32 rows dropped', sum(output_rows) < sum(input_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_pruning' AND type = 'QueryFinish'
);

SELECT '-- 36 both window functions are registered case-insensitively and keep the query spelling, and';
SELECT '--     TPC-DS writes them in upper case, so the spelling must not decide whether the pass fires';
SELECT '36 RANK', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, RANK() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '36b ROW_NUMBER', count() FROM (EXPLAIN actions=1 SELECT p, rn FROM (SELECT p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM t_wtkp) WHERE rn <= 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '36c DENSE_RANK still declines', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, DENSE_RANK() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, RANK() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM t_wtkp) WHERE rk <= 3 ORDER BY p, o, rk;

SELECT '-- 35 exact_rows_before_limit promises an exact `rows_before_limit_at_least`. The rows are counted above';
SELECT '--     the filter on the rank, so dropping rows that filter would discard must not change the count: it is';
SELECT '--     the 9 rows of the three partitions that pass the filter, not the 5 rows of the LIMIT.';
SELECT '35 fires in exact mode', count() FROM (EXPLAIN actions=1 SELECT 1 AS one FROM (SELECT number % 3 AS p, rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 LIMIT 5 SETTINGS exact_rows_before_limit = 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT 1 AS one FROM (SELECT number % 3 AS p, rank() OVER (PARTITION BY number % 3 ORDER BY number ASC) AS rk FROM numbers(20000)) WHERE rk <= 3 LIMIT 5
SETTINGS exact_rows_before_limit = 1, output_format_write_statistics = 0 FORMAT JSONCompact;

SELECT '-- 37 with the storage ordering reused, the window sort is a FinishSorting (a `Prefix sort';
SELECT '--     description` in the plan) rather than the full sort this prefilter can bound, so the pass';
SELECT '--     declines and describeActions must not advertise a hint. Read-in-order is what makes that';
SELECT '--     sort, so it and parallel replicas are pinned; 37b asserts it did, 37c differs in one setting.';
DROP TABLE IF EXISTS t_wtkp_ord;
CREATE TABLE t_wtkp_ord (p UInt8, o UInt8) ENGINE = MergeTree ORDER BY (p, o);
INSERT INTO t_wtkp_ord VALUES (1,10),(1,9),(1,8),(1,8),(1,8),(1,7),(2,10),(2,9),(2,7),(2,7),(3,10),(3,9),(3,8),(3,6),(3,6),(3,6);
SELECT '37 finish sorting declines', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM t_wtkp_ord) WHERE rk <= 3 SETTINGS enable_parallel_replicas = 0, optimize_read_in_order = 1, query_plan_reuse_storage_ordering_for_window_functions = 1) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT '37b the sort really is a FinishSorting', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM t_wtkp_ord) WHERE rk <= 3 SETTINGS enable_parallel_replicas = 0, optimize_read_in_order = 1, query_plan_reuse_storage_ordering_for_window_functions = 1) WHERE explain ILIKE '%Prefix sort description%';
SELECT '37c control, ordering not reused', count() FROM (EXPLAIN actions=1 SELECT p, rk FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM t_wtkp_ord) WHERE rk <= 3 SETTINGS enable_parallel_replicas = 0, optimize_read_in_order = 1, query_plan_reuse_storage_ordering_for_window_functions = 0) WHERE explain ILIKE '%Window top-K prefilter%';
SELECT p, o, rk FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM t_wtkp_ord) WHERE rk <= 3 ORDER BY p, o, rk SETTINGS enable_parallel_replicas = 0, optimize_read_in_order = 1, query_plan_reuse_storage_ordering_for_window_functions = 1;

SELECT '-- 39 thousands of one-row partitions next to one large partition: the large one keeps being pruned,';
SELECT '--     whether it is interleaved with them (39) or follows them (39b). In 39c two chunks of them are given up,';
SELECT '--     the backoff skips the third and the last two are pruned. Pinned like case 32.';
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT number % 2 = 0 ? 0 : number AS p, 20000 - number AS o FROM numbers(20000))) WHERE rk <= 10
SETTINGS max_threads = 1, max_block_size = 8192, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_skew';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '39 rows dropped', sum(output_rows) < sum(input_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_skew' AND type = 'QueryFinish'
);
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT number < 1000 ? number + 1 : 0 AS p, 20000 - number AS o FROM numbers(20000))) WHERE rk <= 10
SETTINGS max_threads = 1, max_block_size = 8192, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_skew_prefix';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '39b rows dropped', sum(output_rows) < sum(input_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_skew_prefix' AND type = 'QueryFinish'
);
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o DESC) AS rk FROM (SELECT number < 16384 ? number + 1 : 0 AS p, 40000 - number AS o FROM numbers(40000))) WHERE rk <= 10
SETTINGS max_threads = 1, max_block_size = 8192, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_skew_retry';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '39c rows in and out', sum(input_rows), sum(output_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_skew_retry' AND type = 'QueryFinish'
);

SELECT '-- 40 a chunk of 950001 partitions is examined in 15 parts of up to 65536 partitions, so the prefilter fits';
SELECT '--     into the memory limit that the query fits into without it. Each part keeps 2 rows of the large partition.';
SELECT count(), sum(o) FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM (SELECT number % 20 = 0 ? 0 : number AS p, number AS o FROM numbers(1000000))) WHERE rk <= 2
SETTINGS query_plan_window_top_k_prefilter = 0, max_threads = 1, max_block_size = 1000000, max_memory_usage = 100000000;
SELECT count(), sum(o) FROM (SELECT p, o, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM (SELECT number % 20 = 0 ? 0 : number AS p, number AS o FROM numbers(1000000))) WHERE rk <= 2
SETTINGS query_plan_window_top_k_prefilter = 1, max_threads = 1, max_block_size = 1000000, max_memory_usage = 100000000,
    log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_parts';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '40 rows in and out', sum(input_rows), sum(output_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_parts' AND type = 'QueryFinish'
);
SELECT '-- 41 a chunk of one-row partitions is given up in its second part, and the next chunk is still pruned.';
SELECT count() FROM (SELECT p, rank() OVER (PARTITION BY p ORDER BY o) AS rk FROM (SELECT number < 300000 ? number + 1 : 0 AS p, number AS o FROM numbers(600000))) WHERE rk <= 4
SETTINGS max_threads = 1, max_block_size = 300000, log_processors_profiles = 1, log_queries = 1, log_comment = '05218_window_top_k_prefilter_parts_retry';
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT '41 rows in and out', sum(input_rows), sum(output_rows) FROM system.processors_profile_log
WHERE event_date >= yesterday() AND name = 'WindowTopKPrefilterTransform' AND query_id IN
(
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND log_comment = '05218_window_top_k_prefilter_parts_retry' AND type = 'QueryFinish'
);

DROP TABLE t_wtkp_ord;
DROP TABLE t_wtkp_dyn;
DROP TABLE t_wtkp_var;
DROP TABLE t_wtkp_ip;
DROP TABLE t_wtkp_merge;
DROP TABLE t_wtkp_mt;
DROP TABLE t_wtkp_ms;
DROP TABLE t_wtkp_sparse;
DROP TABLE t_wtkp;
