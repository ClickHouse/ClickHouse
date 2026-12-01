-- `histogram(M)` statistics after `MODIFY STATISTICS` changed the parameter: the parts built with the old parameter must
-- not degrade the estimates. The estimated rows of `t` are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

SELECT 'M raised: before a merge, a part with the old parameter does not degrade the estimates of the other parts';
CREATE TABLE t (id UInt64, k UInt64, a UInt32 STATISTICS(histogram(1))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, 1, number % 300 FROM numbers(3000);
ALTER TABLE t MODIFY STATISTICS a TYPE histogram(768);
INSERT INTO t SELECT number + 3000, 1, if(number % 2 = 0, 7, number % 300) FROM numbers(200000);

SELECT 'a < 8', abs(estimate - actual) <= 0.01 * actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a < 8) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a < 8) AS actual);
SELECT 'a <= 7', abs(estimate - actual) <= 0.01 * actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a <= 7) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a <= 7) AS actual);

DROP TABLE t;

SELECT 'M raised: a merge builds the statistics of a part with a smaller summary that has evicted rows from the rows';
-- `b` has 100 distinct values, more than the 6 of `histogram(1)`, but fewer than the 192 of `histogram(100)`.
CREATE TABLE t (id UInt64, k UInt64, b UInt32 STATISTICS(histogram(1))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, 1, number % 100 FROM numbers(20000);
ALTER TABLE t MODIFY STATISTICS b TYPE histogram(100);
INSERT INTO t SELECT number + 20000, 1, number * 7 % 100 FROM numbers(200000);
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;

-- The merged statistics are exact.
SELECT 'b = 7', estimate = actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND b = 7) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE b = 7) AS actual);
SELECT 'b = 50', estimate = actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND b = 50) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE b = 50) AS actual);
SELECT 'b < 50', estimate = actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND b < 50) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE b < 50) AS actual);
SELECT 'b > 90', estimate = actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND b > 90) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE b > 90) AS actual);

DROP TABLE t;
DROP TABLE one;
