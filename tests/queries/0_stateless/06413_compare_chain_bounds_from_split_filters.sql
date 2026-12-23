-- a chain of comparisons split across the filters of one read bounds the key for index analysis

-- the runner randomizes it, the test needs an ascending key
SET force_primary_key_reverse_order = 0;

SET optimize_and_compare_chain = 1;
SET query_plan_enable_optimizations = 1;

DROP TABLE IF EXISTS t_chain;
DROP TABLE IF EXISTS t_chain_equal;

CREATE TABLE t_chain (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_chain_equal (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_chain SELECT number, number + 1 FROM numbers(10000);
INSERT INTO t_chain_equal SELECT number, number FROM numbers(10000);

SELECT 'prewhere and where';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'subquery and outer where';
SELECT count() FROM (SELECT * FROM t_chain WHERE a < b) WHERE b < 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain WHERE a < b) WHERE b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'row policy and where';
CREATE ROW POLICY 06413_chain ON t_chain USING a < b TO ALL;
SELECT count() FROM t_chain WHERE b < 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';
DROP ROW POLICY 06413_chain ON t_chain;

SELECT 'optimize_and_compare_chain = 0';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS optimize_and_compare_chain = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS optimize_and_compare_chain = 0) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'query_plan_enable_optimizations = 0';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS query_plan_enable_optimizations = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS query_plan_enable_optimizations = 0) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'the filter has the bound';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 AND a < 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 AND a < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE a < 500 AND b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_equal PREWHERE a <= b WHERE a < 500 AND b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_equal PREWHERE a <= b WHERE b < 500 AND a < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'one conjunction';
SELECT count() FROM t_chain WHERE a < b AND b < 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a < b AND b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'swapped operands';
SELECT count() FROM t_chain PREWHERE b > a WHERE 500 > b;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE b > a WHERE 500 > b) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'the strict bound wins';
SELECT count() FROM t_chain PREWHERE a <= b AND a < b WHERE b <= 500;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a <= b AND a < b WHERE b <= 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b AND a <= b WHERE b <= 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'the smaller bound wins';
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 5000 AND b <= 300 AND b < 9000;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 5000 AND b <= 300 AND b < 9000) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'lower bound';
SELECT count() FROM t_chain_equal PREWHERE a >= b WHERE b > 9499;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_equal PREWHERE a >= b WHERE b > 9499) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'equality cycle';
SELECT count() FROM t_chain_equal PREWHERE a = b AND b = a AND a <= b AND b >= a WHERE b = 77;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_equal PREWHERE a = b AND b = a AND a <= b AND b >= a WHERE b = 77) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'both sides';
SELECT count() FROM t_chain_equal PREWHERE a <= b AND a >= b WHERE b BETWEEN 200 AND 399;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain_equal PREWHERE a <= b AND a >= b WHERE b BETWEEN 200 AND 399) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'the query does not execute the bound';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500) WHERE explain LIKE '%a < 500%' OR explain LIKE '%less(a, 500%';

SELECT 'user indexHint is not evidence';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE indexHint(b < 500)) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

SELECT 'OR is not a chain';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b OR a = 1 WHERE b < 500) WHERE trimLeft(explain) LIKE 'Condition:%' OR trimLeft(explain) LIKE 'Granules:%';

DROP TABLE t_chain;
DROP TABLE t_chain_equal;
