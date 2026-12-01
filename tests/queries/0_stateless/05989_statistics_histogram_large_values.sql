-- `histogram(N, M)` statistics keep values in `Float64`, also in the t-digest of the evicted values: `DateTime` values near
-- 1.7e9 with a resolution of one second, and `Int64` values near 2^40, which `Float32` cannot tell apart. Range estimates
-- over consecutive values are within 0.2% of the rows, and exact at the minimum and the maximum. The estimated rows of `t`
-- are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- The summary of `histogram(128, 16)` has 24 values, so almost all rows are in the t-digest.
CREATE TABLE t (id UInt64, k UInt64, d DateTime STATISTICS(histogram(128, 16)), i Int64 STATISTICS(histogram(128, 16))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- 100000 consecutive values from 1700000037 and from 2^40 + 37.
INSERT INTO t SELECT number, 1, toDateTime(1700000037 + number), 1099511627813 + number FROM numbers(100000);

SELECT 'DateTime';
SELECT 'd < 1700000037', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700000037) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700000037) AS actual);
SELECT 'd < 1700000038', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700000038) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700000038) AS actual);
SELECT 'd < 1700000047', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700000047) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700000047) AS actual);
SELECT 'd < 1700000818', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700000818) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700000818) AS actual);
SELECT 'd < 1700012382', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700012382) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700012382) AS actual);
SELECT 'd < 1700025037', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700025037) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700025037) AS actual);
SELECT 'd < 1700050037', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700050037) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700050037) AS actual);
SELECT 'd < 1700075037', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700075037) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700075037) AS actual);
SELECT 'd < 1700099037', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700099037) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700099037) AS actual);
SELECT 'd < 1700100036', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < 1700100036) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < 1700100036) AS actual);
SELECT 'd <= 1700100036', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d <= 1700100036) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d <= 1700100036) AS actual);

SELECT 'Int64';
SELECT 'i < 1099511627813', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511627813) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511627813) AS actual);
SELECT 'i < 1099511627814', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511627814) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511627814) AS actual);
SELECT 'i < 1099511627823', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511627823) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511627823) AS actual);
SELECT 'i < 1099511628594', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511628594) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511628594) AS actual);
SELECT 'i < 1099511640158', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511640158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511640158) AS actual);
SELECT 'i < 1099511652813', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511652813) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511652813) AS actual);
SELECT 'i < 1099511677813', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511677813) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511677813) AS actual);
SELECT 'i < 1099511702813', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511702813) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511702813) AS actual);
SELECT 'i < 1099511726813', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511726813) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511726813) AS actual);
SELECT 'i < 1099511727812', abs(estimate - actual) <= 0.002 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 1099511727812) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 1099511727812) AS actual);
SELECT 'i <= 1099511727812', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i <= 1099511727812) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i <= 1099511727812) AS actual);

DROP TABLE t;
DROP TABLE one;
