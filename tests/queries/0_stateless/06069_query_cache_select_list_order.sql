-- A query whose SELECT list is a permutation of the SELECT list of a cached query is served from the query result cache in its own column order.

SET use_query_cache = 1, query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;
SET query_cache_tag = '06069_query_cache_select_list_order';

DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt64, b String, c Float64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t VALUES (1, 'z', 0.5), (2, 'y', 1.5), (3, 'x', 2.5), (4, 'x', 3.5);

SELECT '-- permutation';
SELECT a, b, c FROM t ORDER BY a SETTINGS log_comment = 'qc_01' FORMAT TSVWithNames;
SELECT c, a, b FROM t ORDER BY a SETTINGS log_comment = 'qc_02' FORMAT TSVWithNames;

SELECT '-- positional GROUP BY, totals, extremes';
SELECT a % 2 AS k, sum(c) AS s FROM t GROUP BY 1 WITH TOTALS ORDER BY k SETTINGS extremes = 1, log_comment = 'qc_07' FORMAT TSVWithNames;
SELECT sum(c) AS s, a % 2 AS k FROM t GROUP BY 2 WITH TOTALS ORDER BY k SETTINGS extremes = 1, log_comment = 'qc_08' FORMAT TSVWithNames;

SELECT '-- on-disk cache';
SELECT a, c FROM t ORDER BY a SETTINGS query_cache_on_disk_cache_name = 'cache_for_query_results', log_comment = 'qc_25' FORMAT TSVWithNames;
SELECT c, a FROM t ORDER BY a SETTINGS query_cache_on_disk_cache_name = 'cache_for_query_results', enable_reads_from_query_cache = 0, log_comment = 'qc_26' FORMAT TSVWithNames;

-- The other cases use only the on-disk cache: CI runs many copies of the test at once, and the in-memory cache holds 1024 entries.
SET enable_writes_to_query_cache = 0, enable_reads_from_query_cache = 0, query_cache_on_disk_cache_name = 'cache_for_query_results';

SELECT '-- positional ORDER BY';
SELECT a, b FROM t ORDER BY 2, 1 SETTINGS log_comment = 'qc_03' FORMAT TSVWithNames;
SELECT b, a FROM t ORDER BY 1, 2 SETTINGS log_comment = 'qc_04' FORMAT TSVWithNames;
SELECT b, a FROM t ORDER BY 2, 1 SETTINGS log_comment = 'qc_05' FORMAT TSVWithNames;
SELECT a, b FROM t ORDER BY -1, -2 SETTINGS log_comment = 'qc_06' FORMAT TSVWithNames;

SELECT '-- positional LIMIT BY';
SELECT b, a FROM t ORDER BY a LIMIT 1 BY 1 SETTINGS log_comment = 'qc_09' FORMAT TSVWithNames;
SELECT a, b FROM t ORDER BY a LIMIT 1 BY 2 SETTINGS log_comment = 'qc_10' FORMAT TSVWithNames;

SELECT '-- repeated column';
SELECT a, b, a FROM t ORDER BY a SETTINGS log_comment = 'qc_11' FORMAT TSVWithNames;
SELECT a, a, b FROM t ORDER BY a SETTINGS log_comment = 'qc_12' FORMAT TSVWithNames;

SELECT '-- an alias used by another element';
SELECT a + 1 AS x, x * 2 AS d FROM t ORDER BY d SETTINGS log_comment = 'qc_23' FORMAT TSVWithNames;
SELECT x * 2 AS d, a + 1 AS x FROM t ORDER BY d SETTINGS log_comment = 'qc_24' FORMAT TSVWithNames;

SELECT '-- the order matters: ORDER BY ALL';
SELECT b, a FROM t ORDER BY ALL SETTINGS log_comment = 'qc_13' FORMAT TSVWithNames;
SELECT a, b FROM t ORDER BY ALL SETTINGS log_comment = 'qc_14' FORMAT TSVWithNames;

SELECT '-- the order matters: GROUP BY ALL WITH ROLLUP';
SELECT b, a % 2 AS k, count() AS n FROM t GROUP BY ALL WITH ROLLUP ORDER BY b, k, n SETTINGS log_comment = 'qc_15' FORMAT TSVWithNames;
SELECT a % 2 AS k, b, count() AS n FROM t GROUP BY ALL WITH ROLLUP ORDER BY b, k, n SETTINGS log_comment = 'qc_16' FORMAT TSVWithNames;

SELECT '-- the order matters: names of unaliased scalar subqueries';
SELECT (SELECT 1), (SELECT 2) SETTINGS log_comment = 'qc_17' FORMAT TSVWithNames;
SELECT (SELECT 2), (SELECT 1) SETTINGS log_comment = 'qc_18' FORMAT TSVWithNames;

SELECT '-- the order matters: asterisk';
SELECT *, a + 1 AS x FROM t ORDER BY a SETTINGS log_comment = 'qc_21' FORMAT TSVWithNames;
SELECT *, a + 1 AS x FROM t ORDER BY a SETTINGS log_comment = 'qc_21r' FORMAT TSVWithNames;
SELECT a + 1 AS x, * FROM t ORDER BY a SETTINGS log_comment = 'qc_22' FORMAT TSVWithNames;
SELECT a + 1 AS x, * FROM t ORDER BY a SETTINGS log_comment = 'qc_22r' FORMAT TSVWithNames;

SELECT '-- the order matters: names by position of repeated aliases';
SELECT tuple(1 AS x), tuple(2 AS x) SETTINGS log_comment = 'qc_27' FORMAT TSVWithNames;
SELECT tuple(2 AS x), tuple(1 AS x) SETTINGS log_comment = 'qc_28' FORMAT TSVWithNames;

SELECT '-- the order matters: an expression without an alias';
SELECT a, count() FROM t GROUP BY a ORDER BY a SETTINGS log_comment = 'qc_29' FORMAT TSVWithNames;
SELECT count(), a FROM t GROUP BY a ORDER BY a SETTINGS log_comment = 'qc_30' FORMAT TSVWithNames;

SELECT '-- the order matters: untuple';
WITH untuple(tuple()) AS x, untuple((1, 2)) AS y SELECT x, y SETTINGS log_comment = 'qc_31' FORMAT TSVWithNames;
WITH untuple(tuple()) AS x, untuple((1, 2)) AS y SELECT y, x SETTINGS log_comment = 'qc_32' FORMAT TSVWithNames;

SELECT '-- positional GROUPING SETS';
SELECT a % 2 AS k, b, c, count() AS n FROM t GROUP BY GROUPING SETS ((1), (2, 3)) ORDER BY k, b, c, n SETTINGS log_comment = 'qc_33' FORMAT TSVWithNames;
SELECT c, b, count() AS n, a % 2 AS k FROM t GROUP BY GROUPING SETS ((4), (2, 1)) ORDER BY k, b, c, n SETTINGS log_comment = 'qc_34' FORMAT TSVWithNames;
SELECT b, a % 2 AS k, c, count() AS n FROM t GROUP BY GROUPING SETS ((1), (2, 3)) ORDER BY k, b, c, n SETTINGS log_comment = 'qc_35' FORMAT TSVWithNames;

SELECT '-- the order matters: UNION, EXCEPT';
SELECT a, b FROM t WHERE a = 1 UNION ALL SELECT a, b FROM t WHERE a = 0 SETTINGS log_comment = 'qc_36' FORMAT TSVWithNames;
SELECT b, a FROM t WHERE a = 1 UNION ALL SELECT b, a FROM t WHERE a = 0 SETTINGS log_comment = 'qc_37' FORMAT TSVWithNames;
SELECT a, b FROM t EXCEPT SELECT a, b FROM t WHERE a > 1 SETTINGS log_comment = 'qc_38' FORMAT TSVWithNames;
SELECT b, a FROM t EXCEPT SELECT b, a FROM t WHERE a > 1 SETTINGS log_comment = 'qc_39' FORMAT TSVWithNames;

SELECT '-- the order matters: COLUMNS';
SELECT COLUMNS('^[ab]$'), c FROM t ORDER BY a SETTINGS log_comment = 'qc_40' FORMAT TSVWithNames;
SELECT COLUMNS('^[ab]$'), c FROM t ORDER BY a SETTINGS log_comment = 'qc_40r' FORMAT TSVWithNames;
SELECT c, COLUMNS('^[ab]$') FROM t ORDER BY a SETTINGS log_comment = 'qc_41' FORMAT TSVWithNames;
SELECT c, COLUMNS('^[ab]$') FROM t ORDER BY a SETTINGS log_comment = 'qc_41r' FORMAT TSVWithNames;

SELECT '-- the order matters: a lambda called by its alias';
WITH (x -> x + 1) AS f SELECT f(a) AS p, b FROM t ORDER BY a SETTINGS log_comment = 'qc_42' FORMAT TSVWithNames;
WITH (x -> x + 1) AS f SELECT b, f(a) AS p FROM t ORDER BY a SETTINGS log_comment = 'qc_43' FORMAT TSVWithNames;

SELECT '-- the order matters: an aliased scalar subquery';
SELECT (SELECT 1) AS x, (SELECT 2) AS y SETTINGS log_comment = 'qc_44' FORMAT TSVWithNames;
SELECT (SELECT 2) AS y, (SELECT 1) AS x SETTINGS log_comment = 'qc_45' FORMAT TSVWithNames;

SELECT '-- the order matters: INTERSECT';
SELECT a, b FROM t INTERSECT SELECT a, b FROM t WHERE a > 3 SETTINGS log_comment = 'qc_46' FORMAT TSVWithNames;
SELECT b, a FROM t INTERSECT SELECT b, a FROM t WHERE a > 3 SETTINGS log_comment = 'qc_47' FORMAT TSVWithNames;

SELECT '-- the order matters: UNION whose first SELECT is permuted';
SELECT a, c FROM t WHERE a = 0 UNION ALL SELECT a, c FROM t WHERE a = 2 SETTINGS log_comment = 'qc_48' FORMAT TSVWithNames;
SELECT c, a FROM t WHERE a = 0 UNION ALL SELECT a, c FROM t WHERE a = 2 SETTINGS log_comment = 'qc_49' FORMAT TSVWithNames;

SELECT '-- the order matters: two different elements with the same name';
SELECT a + 1 AS x, x FROM t ORDER BY a SETTINGS log_comment = 'qc_50' FORMAT TSVWithNames;
SELECT x, a + 1 AS x FROM t ORDER BY a SETTINGS log_comment = 'qc_51' FORMAT TSVWithNames;

SELECT '-- the order matters: arrayJoin';
SET query_cache_nondeterministic_function_handling = 'save';
SELECT arrayJoin([1, 2]) AS x, arrayJoin([3, 4]) AS y LIMIT 2 SETTINGS log_comment = 'qc_52' FORMAT TSVWithNames;
SELECT arrayJoin([3, 4]) AS y, arrayJoin([1, 2]) AS x LIMIT 2 SETTINGS log_comment = 'qc_53' FORMAT TSVWithNames;
SELECT unnest([1, 2]) AS x, unnest([3, 4]) AS y LIMIT 2 SETTINGS log_comment = 'qc_54' FORMAT TSVWithNames;
SELECT unnest([3, 4]) AS y, unnest([1, 2]) AS x LIMIT 2 SETTINGS log_comment = 'qc_55' FORMAT TSVWithNames;

SELECT '-- the order matters: aliases that refer to each other in a cycle';
SELECT b AS a, c AS b, a AS c FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_56' FORMAT TSVWithNames;
SELECT c AS b, a AS c, b AS a FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_57' FORMAT TSVWithNames;
SELECT a + 1 AS b, b + 1 AS a, a * 1000 AS x FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_58' FORMAT TSVWithNames;
SELECT a * 1000 AS x, a + 1 AS b, b + 1 AS a FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_59' FORMAT TSVWithNames;
WITH c AS b SELECT b AS a, a AS c FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_60' FORMAT TSVWithNames;
WITH c AS b SELECT a AS c, b AS a FROM (SELECT 1 AS a, 10 AS b, 100 AS c) SETTINGS log_comment = 'qc_61' FORMAT TSVWithNames;

SELECT '-- an alias that refers to itself';
SELECT a + 1 AS a, a * 10 AS x FROM (SELECT 1 AS a) SETTINGS log_comment = 'qc_62' FORMAT TSVWithNames;
SELECT a * 10 AS x, a + 1 AS a FROM (SELECT 1 AS a) SETTINGS log_comment = 'qc_63' FORMAT TSVWithNames;

SELECT '-- the alias of a subquery in FROM';
SELECT s.a AS a, s.c AS c FROM (SELECT a, c FROM t) AS s ORDER BY a SETTINGS log_comment = 'qc_64' FORMAT TSVWithNames;
SELECT s.c AS c, s.a AS a FROM (SELECT a, c FROM t) AS s ORDER BY a SETTINGS log_comment = 'qc_65' FORMAT TSVWithNames;

SELECT '-- the order matters: a positional argument with an alias';
SELECT 10 AS a, 20 AS b GROUP BY (1 AS k) HAVING k = 1 SETTINGS log_comment = 'qc_66' FORMAT TSVWithNames;
SELECT 20 AS b, 10 AS a GROUP BY (2 AS k) HAVING k = 1 SETTINGS log_comment = 'qc_67' FORMAT TSVWithNames;

SET use_query_cache = 0;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, query_cache_usage, ProfileEvents['QueryCacheOnDiskHits']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE 'qc\_%'
ORDER BY log_comment;

DROP TABLE t;
