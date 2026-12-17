-- a full sort below limit with ties keeps only the first rows and the ties of the last of them

SET explain_query_plan_default = 'legacy', enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt32, b Nullable(Int32), c UInt8, s String) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(25000);
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(25000, 25000);
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(50000, 25000);
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(75000, 25000);

SELECT 'plan', countIf(explain LIKE '%Limit 5 with ties%') FROM (EXPLAIN actions = 1 SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES);
SELECT 'plan, payload computed above the sort', countIf(explain LIKE '%Limit 5 with ties%') FROM (EXPLAIN actions = 1 SELECT a, toString(c) FROM t ORDER BY a LIMIT 5 WITH TIES);
SELECT 'plan, exact rows before limit', countIf(explain LIKE '%with ties%') FROM (EXPLAIN actions = 1 SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES SETTINGS exact_rows_before_limit = 1);

-- each query is compared with the rows of rank() <= n
SELECT 'one key', count(), (count(), sum(cityHash64(a))) = (SELECT (count(), sum(cityHash64(a))) FROM (SELECT a, rank() OVER (ORDER BY a) AS r FROM t) WHERE r <= 5)
FROM (SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES);

SELECT 'one thread', count(), (count(), sum(cityHash64(a))) = (SELECT (count(), sum(cityHash64(a))) FROM (SELECT a, rank() OVER (ORDER BY a) AS r FROM t) WHERE r <= 5)
FROM (SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES) SETTINGS max_threads = 1;

SELECT 'two keys', count(), (count(), sum(cityHash64(a, ifNull(b, -1)))) = (SELECT (count(), sum(cityHash64(a, ifNull(b, -1)))) FROM (SELECT a, b, rank() OVER (ORDER BY a DESC, b NULLS FIRST) AS r FROM t) WHERE r <= 30)
FROM (SELECT a, b FROM t ORDER BY a DESC, b NULLS FIRST LIMIT 30 WITH TIES);

SELECT 'nullable key', count(), (count(), sum(cityHash64(ifNull(b, -1)))) = (SELECT (count(), sum(cityHash64(ifNull(b, -1)))) FROM (SELECT b, rank() OVER (ORDER BY b DESC NULLS FIRST) AS r FROM t) WHERE r <= 3)
FROM (SELECT b FROM t ORDER BY b DESC NULLS FIRST LIMIT 3 WITH TIES);

SELECT 'string key', count(), (count(), sum(cityHash64(s, a))) = (SELECT (count(), sum(cityHash64(s, a))) FROM (SELECT s, a, rank() OVER (ORDER BY s DESC, a) AS r FROM t) WHERE r <= 17)
FROM (SELECT s, a FROM t ORDER BY s DESC, a LIMIT 17 WITH TIES);

SELECT 'low cardinality and tuple keys', count(), (count(), sum(cityHash64(s, a))) = (SELECT (count(), sum(cityHash64(s, a))) FROM (SELECT s, a, rank() OVER (ORDER BY toLowCardinality(s), (a, 1) DESC) AS r FROM t) WHERE r <= 9)
FROM (SELECT s, a FROM t ORDER BY toLowCardinality(s), (a, 1) DESC LIMIT 9 WITH TIES);

SELECT 'float key with nan', count(), (count(), sum(cityHash64(toString(f)))) = (SELECT (count(), sum(cityHash64(toString(f)))) FROM (SELECT f, rank() OVER (ORDER BY f DESC) AS r FROM (SELECT if(a % 10 = 0, nan, a % 3) AS f FROM t)) WHERE r <= 3)
FROM (SELECT if(a % 10 = 0, nan, a % 3) AS f FROM t ORDER BY f DESC LIMIT 3 WITH TIES);

SELECT 'small blocks', count(), (count(), sum(cityHash64(a, s))) = (SELECT (count(), sum(cityHash64(a, s))) FROM (SELECT a, s, rank() OVER (ORDER BY a, s) AS r FROM t) WHERE r <= 40)
FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 40 WITH TIES) SETTINGS max_block_size = 1000;

-- a limit this large turns on the threshold filter of the partial sort
SELECT 'large limit', count(), (count(), sum(cityHash64(a, s))) = (SELECT (count(), sum(cityHash64(a, s))) FROM (SELECT a, s, rank() OVER (ORDER BY a, s) AS r FROM t) WHERE r <= 1990)
FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 1990 WITH TIES) SETTINGS max_block_size = 5000;

SELECT 'remerge', count(), (count(), sum(cityHash64(a))) = (SELECT (count(), sum(cityHash64(a))) FROM (SELECT a, rank() OVER (ORDER BY a) AS r FROM t) WHERE r <= 5)
FROM (SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES) SETTINGS max_block_size = 1000, max_bytes_before_remerge_sort = 1;

SELECT 'external sort', count(), (count(), sum(cityHash64(a, s))) = (SELECT (count(), sum(cityHash64(a, s))) FROM (SELECT a, s, rank() OVER (ORDER BY a, s) AS r FROM t) WHERE r <= 40)
FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 40 WITH TIES) SETTINGS max_block_size = 5000, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0;

SELECT 'all rows tie', count() FROM (SELECT c FROM t ORDER BY c LIMIT 3 WITH TIES);
SELECT 'constant key', count() FROM (SELECT a FROM t ORDER BY 1 + 1 LIMIT 3 WITH TIES) SETTINGS enable_positional_arguments = 0;
SELECT 'offset', count(), min(a), max(a) FROM (SELECT a FROM t ORDER BY a LIMIT 10 OFFSET 250 WITH TIES);
SELECT 'limit above the rows', count() FROM (SELECT a FROM t ORDER BY a LIMIT 200000 WITH TIES);

DROP TABLE t;
