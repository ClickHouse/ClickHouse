-- `histogram(M)` statistics: a purge of the summary of the most common values subtracts the counter of the most common
-- value after the first `size` ones from all counters, and the summary counts 4096 values more than its size exactly
-- before it purges. So a value with a few rows does not evict values with many rows, neither in a part nor when parts are
-- merged, and on skewed data the summary keeps almost as many certainly frequent values as it has counters. Those are
-- estimated exactly. The estimated rows of a table are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;
-- The rows of an `INSERT` are inserted into one part.
SET max_insert_threads = 1;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS z;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- The summary of `histogram(16)` has 24 values. The 24 even values from 1000 to 1046 have 10000 rows each, and the odd
-- value 1001 has one row. The purge subtracts 1, the counter of the 25th most common value, and keeps the 24 values with
-- their exact rows. The maximum error is 1, so a value that does not occur, like 1003, is estimated with at most 1 row.
-- The table has the default `auto_statistics_types`, `basic` and `uniq_v2`.
CREATE TABLE t (id UInt64, k UInt64, v UInt32 STATISTICS(histogram(16))) ENGINE = MergeTree ORDER BY id;

SELECT 'One part';
INSERT INTO t SELECT number, 1, if(number < 240000, 1000 + 2 * (number % 24), 1001) FROM numbers(240001);
SELECT 'one part', 'v = 1000', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1000) AS actual);
SELECT 'one part', 'v = 1046', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1046) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1046) AS actual);
SELECT 'one part', 'v = 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1001) AS actual);
SELECT 'one part', 'v = 1003', estimate <= 1, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1003) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1003) AS actual);
SELECT 'one part', 'v <= 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v <= 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v <= 1022) AS actual);
SELECT 'one part', 'v < 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v < 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v < 1022) AS actual);
SELECT 'one part', 'v > 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v > 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v > 1001) AS actual);

SELECT 'A part with the 24 values and a part with one row of another value';
TRUNCATE TABLE t;
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, 1, 1000 + 2 * (number % 24) FROM numbers(240000);
INSERT INTO t SELECT 240000, 1, 1001;
SELECT 'two parts', 'v = 1000', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1000) AS actual);
SELECT 'two parts', 'v = 1046', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1046) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1046) AS actual);
SELECT 'two parts', 'v = 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1001) AS actual);
SELECT 'two parts', 'v = 1003', estimate <= 1, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1003) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1003) AS actual);
SELECT 'two parts', 'v <= 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v <= 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v <= 1022) AS actual);
SELECT 'two parts', 'v < 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v < 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v < 1022) AS actual);
SELECT 'two parts', 'v > 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v > 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v > 1001) AS actual);

SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;
SELECT 'merged', 'v = 1000', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1000) AS actual);
SELECT 'merged', 'v = 1046', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1046) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1046) AS actual);
SELECT 'merged', 'v = 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1001) AS actual);
SELECT 'merged', 'v = 1003', estimate <= 1, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v = 1003) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v = 1003) AS actual);
SELECT 'merged', 'v <= 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v <= 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v <= 1022) AS actual);
SELECT 'merged', 'v < 1022', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v < 1022) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v < 1022) AS actual);
SELECT 'merged', 'v > 1001', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND v > 1001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE v > 1001) AS actual);

-- Zipf-like with exponent 1.1 over 20000 ranks: rank r has the value `r * 7919 % 100003`. The summary of `histogram(64)`
-- has 96 values. The most common values (ranks 1, 10, 16, 30, 40 and 60) are estimated exactly, also when the estimator
-- merges the summaries of four parts.
CREATE TABLE z (id UInt64, k UInt64, z UInt32 STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';

SELECT 'Skewed data, one part';
INSERT INTO z SELECT number, 1, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 FROM numbers(1000000);
SELECT 'one part', 'z = 7919', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 7919) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 7919) AS actual);
SELECT 'one part', 'z = 79190', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 79190) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 79190) AS actual);
SELECT 'one part', 'z = 26701', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 26701) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 26701) AS actual);
SELECT 'one part', 'z = 37564', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 37564) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 37564) AS actual);
SELECT 'one part', 'z = 16751', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 16751) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 16751) AS actual);
SELECT 'one part', 'z = 75128', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 75128) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 75128) AS actual);

SELECT 'Skewed data, four parts';
TRUNCATE TABLE z;
SYSTEM STOP MERGES z;
INSERT INTO z SELECT number, 1, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 FROM numbers(0, 250000);
INSERT INTO z SELECT number, 1, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 FROM numbers(250000, 250000);
INSERT INTO z SELECT number, 1, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 FROM numbers(500000, 250000);
INSERT INTO z SELECT number, 1, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 FROM numbers(750000, 250000);
SELECT 'four parts', 'z = 7919', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 7919) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 7919) AS actual);
SELECT 'four parts', 'z = 79190', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 79190) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 79190) AS actual);
SELECT 'four parts', 'z = 26701', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 26701) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 26701) AS actual);
SELECT 'four parts', 'z = 37564', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 37564) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 37564) AS actual);
SELECT 'four parts', 'z = 16751', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 16751) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 16751) AS actual);
SELECT 'four parts', 'z = 75128', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 'z\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM z, one WHERE z.k = one.k AND z = 75128) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM z WHERE z = 75128) AS actual);

DROP TABLE t;
DROP TABLE z;
DROP TABLE one;
