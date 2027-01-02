-- a chain of comparisons split across the filters of one read bounds the key for index analysis

-- the runner randomizes it
SET optimize_and_compare_chain = 1;

DROP TABLE IF EXISTS t_chain;
CREATE TABLE t_chain (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100;
INSERT INTO t_chain SELECT number, number + 1 FROM numbers(1000);

-- throws unless the bound limits the read to the granules with a < 500
SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS max_rows_to_read = 600;

SELECT 'prewhere and where', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500) WHERE explain LIKE '%Condition:%';
SELECT 'subquery and outer where', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain WHERE a < b) WHERE b < 500) WHERE explain LIKE '%Condition:%';

CREATE ROW POLICY 06413_chain ON t_chain USING a < b TO ALL;
SELECT 'row policy and where', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE b < 500) WHERE explain LIKE '%Condition:%';
DROP ROW POLICY 06413_chain ON t_chain;

SELECT 'optimize_and_compare_chain = 0', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS optimize_and_compare_chain = 0) WHERE explain LIKE '%Condition:%';
SELECT 'query_plan_enable_optimizations = 0', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500 SETTINGS query_plan_enable_optimizations = 0) WHERE explain LIKE '%Condition:%';

SELECT 'one conjunction', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain WHERE a < b AND b < 500) WHERE explain LIKE '%Condition:%';
SELECT 'the filter has the bound', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a <= b WHERE a < 500 AND b < 500) WHERE explain LIKE '%Condition:%';
SELECT 'the filter has the bound', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a <= b WHERE b < 500 AND a < 500) WHERE explain LIKE '%Condition:%';
SELECT 'the tightest bound', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a <= b AND a < b WHERE b < 5000 AND b <= 300) WHERE explain LIKE '%Condition:%';
SELECT 'the tightest bound', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b AND a <= b WHERE b <= 300 AND b < 5000) WHERE explain LIKE '%Condition:%';
SELECT 'constants of different types', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain PREWHERE a <= b WHERE b < 5000.) WHERE b <= 300) WHERE explain LIKE '%Condition:%';
SELECT 'constants of different types', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM (SELECT * FROM t_chain PREWHERE a <= b WHERE b <= 300) WHERE b < 5000.) WHERE explain LIKE '%Condition:%';
SELECT 'both sides', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a <= b AND a >= b WHERE b > 199 AND 400 > b) WHERE explain LIKE '%Condition:%';
SELECT 'equality cycle', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a = b AND b = a AND a <= b AND b >= a WHERE b = 77) WHERE explain LIKE '%Condition:%';
SELECT 'user indexHint is not evidence', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE indexHint(b < 500)) WHERE explain LIKE '%Condition:%';
SELECT 'OR is not a chain', extract(explain, 'Condition: .*') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_chain PREWHERE a < b OR a = 1 WHERE b < 500) WHERE explain LIKE '%Condition:%';

SELECT 'executed bounds', count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_chain PREWHERE a < b WHERE b < 500) WHERE explain LIKE '%a < 500%';

DROP TABLE t_chain;

-- with FINAL the filter before the merge and the filter after it see different values of b
DROP TABLE IF EXISTS t_chain_final;
CREATE TABLE t_chain_final (a UInt64, b UInt64) ENGINE = SummingMergeTree ORDER BY a;
SYSTEM STOP MERGES t_chain_final;
INSERT INTO t_chain_final VALUES (1, 1);
INSERT INTO t_chain_final VALUES (1, 1);

SELECT 'final, prewhere', * FROM t_chain_final FINAL PREWHERE a >= b WHERE b > 1 SETTINGS apply_prewhere_after_final = 0;

CREATE ROW POLICY 06413_chain_final ON t_chain_final USING a >= b TO ALL;
SELECT 'final, row policy', * FROM t_chain_final FINAL WHERE b > 1 SETTINGS apply_row_policy_after_final = 0;
DROP ROW POLICY 06413_chain_final ON t_chain_final;

DROP TABLE t_chain_final;

-- QBit has an equality and no order, so its equalities give no bounds
SET allow_experimental_qbit_type = 1;
CREATE TABLE t_chain_qbit (a QBit(Float32, 1), b QBit(Float32, 1)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_chain_qbit SELECT [1]::QBit(Float32, 1), [1]::QBit(Float32, 1);
SELECT 'equality without an order', count() FROM t_chain_qbit PREWHERE a = b WHERE a = [1]::QBit(Float32, 1) AND b = [2]::QBit(Float32, 1);
DROP TABLE t_chain_qbit;

-- the comparison of Dynamic values in a tuple has no single order, so it makes no chain
CREATE TABLE t_chain_dynamic (a Tuple(Dynamic), b Tuple(Dynamic), INDEX ia a TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_chain_dynamic SELECT tuple(toDecimal64('36028797018963966.9', 1)::Dynamic), tuple(toInt64(36028797018963967)::Dynamic);
SELECT 'comparison without one order', count() FROM t_chain_dynamic PREWHERE a < b WHERE b < tuple(toFloat64(36028797018963968)::Dynamic);
DROP TABLE t_chain_dynamic;
