-- Tags: no-fasttest
-- no-fasttest: the `multiMatchAny` row needs Vectorscan
-- Random settings limits: optimize_or_like_chain=(1, None)

-- A nested `OR` of `LIKE`s is rewritten like the same flat chain: https://github.com/ClickHouse/ClickHouse/issues/135262

SET optimize_or_like_chain_min_substrings = 4;

DROP TABLE IF EXISTS t_or_like_nested;
CREATE TABLE t_or_like_nested (s String, t String, n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_or_like_nested SELECT toString(number), toString(number * 7), number FROM numbers(100);

SELECT 'balanced';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'))) WHERE explain ILIKE '%function_name: multiSearchAny,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'))) WHERE explain ILIKE '%function_name: indexHint,%';

SELECT 'function form';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE or(or(like(s, '%1%'), like(s, '%2%')), or(like(s, '%3%'), like(s, '%4%')))) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'left-deep';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (((s LIKE '%1%' OR s LIKE '%2%') OR s LIKE '%3%') OR s LIKE '%4%')) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'ilike';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s ILIKE '%1%') OR (s ILIKE '%2%')) OR ((s ILIKE '%3%') OR (s ILIKE '%4%'))) WHERE explain ILIKE '%function_name: multiSearchAnyCaseInsensitiveUTF8,%';

SELECT 'two columns';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%')) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'mixed';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR n = 0) WHERE explain ILIKE '%function_name: indexHint,%';

SELECT 'results';
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'));
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) SETTINGS optimize_or_like_chain = 0;
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%');
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%') SETTINGS optimize_or_like_chain = 0;

SELECT 'group by keys';
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY (s LIKE '%1%') OR (s LIKE '%2%'), (s LIKE '%3%') OR (s LIKE '%4%') ORDER BY ALL;
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY s LIKE '%1%', s LIKE '%2%', s LIKE '%3%', s LIKE '%4%' ORDER BY ALL;
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY ROLLUP((s LIKE '%1%') OR (s LIKE '%2%'), (s LIKE '%3%') OR (s LIKE '%4%')) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e FROM t_or_like_nested GROUP BY s) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'result type';
SELECT n, (toNullable(n) = 1 OR CAST(n % 2, 'Bool')) OR ((s LIKE '%1%' OR s LIKE '%2%') OR (s LIKE '%3%' OR s LIKE '%4%')) FROM t_or_like_nested WHERE n < 6 ORDER BY n;
SELECT n, (toNullable(n) = 1 OR CAST(n % 2, 'Bool')) OR ((s LIKE '%1%' OR s LIKE '%2%') OR (s LIKE '%3%' OR s LIKE '%4%')) FROM t_or_like_nested WHERE n < 6 ORDER BY n SETTINGS optimize_or_like_chain = 0;

SELECT 'multiMatchAny';
SET allow_hyperscan = 1, max_hyperscan_regexp_length = 0, max_hyperscan_regexp_total_length = 0, optimize_or_like_chain_min_patterns = 4;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%'))) WHERE explain ILIKE '%function_name: multiMatchAny,%';
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%'));
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%')) SETTINGS optimize_or_like_chain = 0;

DROP TABLE t_or_like_nested;
