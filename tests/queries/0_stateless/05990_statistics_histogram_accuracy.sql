-- Range estimates of `histogram(M)` statistics merged from four parts are within 0.5% of the rows for uniform,
-- exponential, skewed and integer data. The estimates of `x^2`, whose rows the summary almost all evicts, are accurate
-- at its quartiles, where an interpolation between its minimum and maximum would estimate a quarter of the rows below
-- the first quartile. The estimated rows of a table are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS source;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS squares;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- `u` is uniform in [0, 1000000), `e` is `exp` of a uniform value in [0, 10), `z` is Zipf-like with exponent 1.1 over
-- 20000 ranks, which are spread over [0, 100003) (the most common value 7919 has 11% of the rows, 15838 has 6%), and `i`
-- is a uniform integer in [0, 50000).
CREATE VIEW source AS SELECT
    number AS id,
    1 AS k,
    (cityHash64(number) % 1000000000) / 1000 AS u,
    exp(10 * (cityHash64(number, 1) % 1000000) / 1000000) AS e,
    (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 AS z,
    cityHash64(number, 3) % 50000 AS i
FROM numbers(200000);

CREATE TABLE t
(
    id UInt64,
    k UInt64,
    u Float64 STATISTICS(histogram(64)),
    e Float64 STATISTICS(histogram(64)),
    z Float64 STATISTICS(histogram(64)),
    i UInt32 STATISTICS(histogram(64))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS auto_statistics_types = '';

-- Four parts, merged in one merge.
SYSTEM STOP MERGES t;
INSERT INTO t SELECT * FROM source WHERE id < 50000;
INSERT INTO t SELECT * FROM source WHERE id >= 50000 AND id < 100000;
INSERT INTO t SELECT * FROM source WHERE id >= 100000 AND id < 150000;
INSERT INTO t SELECT * FROM source WHERE id >= 150000;
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;

SELECT 'Uniform';
SELECT 'u < 1000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 1000) AS actual);
SELECT 'u < 10000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 10000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 10000) AS actual);
SELECT 'u < 250000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 250000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 250000) AS actual);
SELECT 'u < 500000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 500000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 500000) AS actual);
SELECT 'u < 750000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 750000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 750000) AS actual);
SELECT 'u < 990000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND u < 990000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE u < 990000) AS actual);

SELECT 'Exponential';
SELECT 'e < 1.105', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 1.105) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 1.105) AS actual);
SELECT 'e < 2.718', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 2.718) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 2.718) AS actual);
SELECT 'e < 148.4', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 148.4) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 148.4) AS actual);
SELECT 'e < 1808', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 1808) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 1808) AS actual);
SELECT 'e < 8103', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 8103) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 8103) AS actual);
SELECT 'e < 19930', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND e < 19930) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE e < 19930) AS actual);

SELECT 'Zipf-like';
SELECT 'z < 7919', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z < 7919) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z < 7919) AS actual);
SELECT 'z <= 7919', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z <= 7919) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z <= 7919) AS actual);
SELECT 'z < 15838', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z < 15838) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z < 15838) AS actual);
SELECT 'z <= 15838', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z <= 15838) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z <= 15838) AS actual);
SELECT 'z < 50000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z < 50000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z < 50000) AS actual);
SELECT 'z <= 50000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z <= 50000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z <= 50000) AS actual);
SELECT 'z < 90000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z < 90000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z < 90000) AS actual);
SELECT 'z <= 90000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND z <= 90000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE z <= 90000) AS actual);

SELECT 'Integers';
SELECT 'i < 100', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 100) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 100) AS actual);
SELECT 'i <= 100', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i <= 100) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i <= 100) AS actual);
SELECT 'i < 25000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 25000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 25000) AS actual);
SELECT 'i <= 25000', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i <= 25000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i <= 25000) AS actual);
SELECT 'i < 49900', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i < 49900) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i < 49900) AS actual);
SELECT 'i <= 49900', abs(estimate - actual) <= 0.005 * 200000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND i <= 49900) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE i <= 49900) AS actual);

SELECT 'Evicted values';
-- The values are distinct, so the summary of `histogram(1)` evicts all but the last few rows, and the estimates come
-- from the t-digest. The quartiles of `x` are 2500^2, 5000^2 and 7500^2, and its maximum is 9999^2.
CREATE TABLE squares (id UInt64, k UInt64, x Float64 STATISTICS(histogram(1))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO squares SELECT number, 1, number * number FROM numbers(10000);

SELECT 'x < 6250000', abs(estimate - actual) <= 10, actual FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x < 6250000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x < 6250000) AS actual);
SELECT 'x < 25000000', abs(estimate - actual) <= 10, actual FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x < 25000000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x < 25000000) AS actual);
SELECT 'x < 56250000', abs(estimate - actual) <= 10, actual FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x < 56250000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x < 56250000) AS actual);
SELECT 'x < 99980001', abs(estimate - actual) <= 10, actual FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x < 99980001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x < 99980001) AS actual);
-- Values outside of the range of the evicted values are known to be absent, a value inside of it is not.
SELECT 'x = -1', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x = -1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x = -1) AS actual);
SELECT 'x = 1000000000', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x = 1000000000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x = 1000000000) AS actual);
SELECT 'x = 1522756', estimate BETWEEN 1 AND 0.01 * 10000, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'squares\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM squares, one WHERE squares.k = one.k AND x = 1522756) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM squares WHERE x = 1522756) AS actual);

DROP TABLE t;
DROP TABLE squares;
DROP TABLE source;
DROP TABLE one;
