-- `histogram(N, M)` statistics give exact estimates while the summary of the most common values has not evicted any rows:
-- for a column with at most as many distinct values as the summary size, also across merged parts. The estimated rows of
-- a table are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS lc;
DROP TABLE IF EXISTS merged;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

SELECT 'Duplicates and range endpoints';
CREATE TABLE t (id UInt64, k UInt64, x Int32 STATISTICS(histogram(8, 64))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- 0, 1 and 2 occur 3000, 4000 and 5000 times.
INSERT INTO t SELECT number, 1, multiIf(number < 3000, 0, number < 7000, 1, 2) FROM numbers(12000);

SELECT 'x = 1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = 1) AS actual);
SELECT 'x < 1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x < 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x < 1) AS actual);
SELECT 'x <= 1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x <= 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x <= 1) AS actual);
SELECT 'x > 1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > 1) AS actual);
SELECT 'x >= 1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x >= 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x >= 1) AS actual);
SELECT 'x >= 0 AND x <= 2', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x >= 0 AND x <= 2) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x >= 0 AND x <= 2) AS actual);
SELECT 'x >= 0 AND x < 2', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x >= 0 AND x < 2) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x >= 0 AND x < 2) AS actual);
SELECT 'x > 0 AND x <= 2', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > 0 AND x <= 2) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > 0 AND x <= 2) AS actual);
SELECT 'x > 0 AND x < 2', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > 0 AND x < 2) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > 0 AND x < 2) AS actual);
SELECT 'x = 3', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = 3) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = 3) AS actual);
SELECT 'x < 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x < 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x < 0) AS actual);

SELECT 'LowCardinality';
CREATE TABLE lc (id UInt64, k UInt64, x LowCardinality(Int32) STATISTICS(histogram(8, 64))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO lc SELECT number, 1, number % 10 FROM numbers(100);

SELECT 'x < 5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'lc\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM lc, one WHERE lc.k = one.k AND x < 5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM lc WHERE x < 5) AS actual);
SELECT 'x = 3', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'lc\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM lc, one WHERE lc.k = one.k AND x = 3) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM lc WHERE x = 3) AS actual);
SELECT 'x >= 7', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'lc\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM lc, one WHERE lc.k = one.k AND x >= 7) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM lc WHERE x >= 7) AS actual);

-- 24 distinct values `-10 + 2.5 * r` for r in [0, 23], skewed towards small r. The summary size of `histogram(8, 24)` is
-- 24, so the statistics of the parts and the statistics merged from them are exact.
CREATE TABLE merged (id UInt64, k UInt64, x Float64 STATISTICS(histogram(8, 24))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- Keep the three parts, so the estimator merges their statistics.
SYSTEM STOP MERGES merged;
INSERT INTO merged SELECT number, 1, -10 + 2.5 * (cityHash64(number, 1) % (cityHash64(number, 2) % 24 + 1)) FROM numbers(0, 5000);
INSERT INTO merged SELECT number, 1, -10 + 2.5 * (cityHash64(number, 1) % (cityHash64(number, 2) % 24 + 1)) FROM numbers(5000, 5000);
INSERT INTO merged SELECT number, 1, -10 + 2.5 * (cityHash64(number, 1) % (cityHash64(number, 2) % 24 + 1)) FROM numbers(10000, 5000);

SELECT 'Few distinct values in three parts';
SELECT 'x = -10', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = -10) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = -10) AS actual);
SELECT 'x = 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = 47.5) AS actual);
SELECT 'x = -8.75', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = -8.75) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = -8.75) AS actual);
SELECT 'x = 1000', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = 1000) AS actual);
SELECT 'x < 5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x < 5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x < 5) AS actual);
SELECT 'x <= 5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x <= 5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x <= 5) AS actual);
SELECT 'x > 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x > 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x > 47.5) AS actual);
SELECT 'x >= 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x >= 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x >= 47.5) AS actual);
SELECT 'x > -8.75 AND x < 20', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x > -8.75 AND x < 20) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x > -8.75 AND x < 20) AS actual);
SELECT 'x >= -10 AND x <= 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x >= -10 AND x <= 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x >= -10 AND x <= 47.5) AS actual);

SELECT 'Few distinct values after OPTIMIZE FINAL';
SYSTEM START MERGES merged;
OPTIMIZE TABLE merged FINAL;

SELECT 'x = -10', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = -10) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = -10) AS actual);
SELECT 'x = 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = 47.5) AS actual);
SELECT 'x = -8.75', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = -8.75) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = -8.75) AS actual);
SELECT 'x = 1000', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x = 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x = 1000) AS actual);
SELECT 'x < 5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x < 5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x < 5) AS actual);
SELECT 'x <= 5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x <= 5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x <= 5) AS actual);
SELECT 'x > 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x > 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x > 47.5) AS actual);
SELECT 'x >= 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x >= 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x >= 47.5) AS actual);
SELECT 'x > -8.75 AND x < 20', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x > -8.75 AND x < 20) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x > -8.75 AND x < 20) AS actual);
SELECT 'x >= -10 AND x <= 47.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'merged\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM merged, one WHERE merged.k = one.k AND x >= -10 AND x <= 47.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM merged WHERE x >= -10 AND x <= 47.5) AS actual);

DROP TABLE t;
DROP TABLE lc;
DROP TABLE merged;
DROP TABLE one;
