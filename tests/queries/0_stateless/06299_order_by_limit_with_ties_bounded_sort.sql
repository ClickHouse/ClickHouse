-- the sort below limit with ties keeps only the first rows and their ties

SET explain_query_plan_default = 'legacy', enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt32, b Nullable(Int32), c UInt8, s String) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(50000);
INSERT INTO t SELECT number % 1000, if(number % 7 = 0, NULL, number % 5), 0, toString(number % 13) FROM numbers(50000, 50000);

SELECT 'plan', countIf(explain LIKE '%Limit 5 with ties%') FROM (EXPLAIN actions = 1 SELECT a, toString(c) FROM t ORDER BY a LIMIT 5 WITH TIES);
SELECT 'plan, exact rows before limit', countIf(explain LIKE '%with ties%') FROM (EXPLAIN actions = 1 SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES SETTINGS exact_rows_before_limit = 1);

SELECT 'one key', count(), max(a) FROM (SELECT a FROM t ORDER BY a LIMIT 5 WITH TIES);
SELECT 'two keys', count(), min(a), count(b) FROM (SELECT a, b FROM t ORDER BY a DESC, b NULLS FIRST LIMIT 3 WITH TIES);
SELECT 'nullable key', count(), count(b) FROM (SELECT b FROM t ORDER BY b DESC NULLS FIRST LIMIT 3 WITH TIES);
SELECT 'nullable key, nulls last', count(), max(b) FROM (SELECT b FROM t ORDER BY b LIMIT 3 WITH TIES);
SELECT 'all rows tie', count() FROM (SELECT c FROM t ORDER BY c LIMIT 3 WITH TIES);
SELECT 'offset', count(), min(a), max(a) FROM (SELECT a FROM t ORDER BY a LIMIT 10 OFFSET 250 WITH TIES);

-- a limit this large turns on the threshold filter of the partial sort
SELECT 'large limit', count(), max((a, s)) FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 1990 WITH TIES) SETTINGS max_block_size = 5000;
SELECT 'remerge', count(), max((a, s)) FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 40 WITH TIES) SETTINGS max_block_size = 1000, max_bytes_before_remerge_sort = 1;
SELECT 'external sort', count(), max((a, s)) FROM (SELECT a, s FROM t ORDER BY a, s LIMIT 40 WITH TIES) SETTINGS max_block_size = 5000, max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0;

DROP TABLE t;
