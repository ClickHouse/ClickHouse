-- `histogram(N, M)` statistics of a `Nullable(Float64)` column with NULL, NaN, infinities and both zeros: NULL is counted
-- separately, NaN is never in a range, the infinities are below or above all finite values, and `-0.0` and `0.0` are one
-- value. All estimates are exact. The estimated rows of `t` are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

CREATE TABLE t (id UInt64, k UInt64, x Nullable(Float64) STATISTICS(histogram(8, 64))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- Every value occurs 1000 times.
INSERT INTO t SELECT number, 1, [-inf, -1, -0., 0, 1, inf, nan, NULL][number % 8 + 1] FROM numbers(8000);

SELECT 'x IS NULL', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x IS NULL) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x IS NULL) AS actual);
SELECT 'x IS NOT NULL', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x IS NOT NULL) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x IS NOT NULL) AS actual);
SELECT 'x < 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x < 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x < 0) AS actual);
SELECT 'x <= 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x <= 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x <= 0) AS actual);
SELECT 'x > 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > 0) AS actual);
SELECT 'x >= 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x >= 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x >= 0) AS actual);
SELECT 'x = 0', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = 0) AS actual);
SELECT 'x = -0.', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = -0.) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = -0.) AS actual);
SELECT 'x < inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x < inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x < inf) AS actual);
SELECT 'x <= inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x <= inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x <= inf) AS actual);
SELECT 'x > -inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > -inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > -inf) AS actual);
SELECT 'x >= -inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x >= -inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x >= -inf) AS actual);
SELECT 'x = inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = inf) AS actual);
SELECT 'x = -inf', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = -inf) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = -inf) AS actual);
SELECT 'x < nan', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x < nan) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x < nan) AS actual);
SELECT 'x = nan', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x = nan) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x = nan) AS actual);
SELECT 'x > -0.5 AND x < 0.5', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND x > -0.5 AND x < 0.5) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE x > -0.5 AND x < 0.5) AS actual);

DROP TABLE t;
DROP TABLE one;
