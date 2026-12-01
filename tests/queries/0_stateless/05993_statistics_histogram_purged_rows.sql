-- `histogram(M)` statistics: a purge of the summary of the most common values subtracts the median of the counters from
-- every counter, and a tracked value remembers the rows that purges subtracted from it while it was tracked. A heavy
-- value inside a dense tail that the summary tracked from its first row is estimated exactly by `=`, although purges
-- subtracted many of its rows, and `<=` and `<` differ by that estimate. A value that a purge deleted and that entered
-- the summary again remembers only the rows since then. The estimated rows of `t` are read from the plan of a join with
-- a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;
-- The rows of an `INSERT` are inserted into one part.
SET max_insert_threads = 1;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- The summary of `histogram(6)` has 6 values. 40% of the rows are 5000, and most of the others are spread over 5960
-- values in [1, 9999] whose last digit is between 1 and 6, 2 to 10 rows each, so almost every purge subtracts 1 from the
-- counter of 5000 and deletes the other counters. 7000 occurs alone every 250 rows in the first 25000 rows, so purges
-- delete it 100 times, and in 20% of the rows after them, so it enters the summary again and stays. Its 100 earlier rows
-- are in the t-digest of the evicted rows, merged with the rows of other values, so it is estimated by its 15000 rows
-- since it entered again.
CREATE TABLE t (id UInt64, k UInt64, f Float64 STATISTICS(histogram(6))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';

-- One part.
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 4, 5000, number % 10 < 6 AND (number >= 25000 OR number % 250 = 4), 7000, (number * 7919) % 10000) FROM numbers(0, 100000);
SELECT 'one part', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'one part', 'f = 5000', equal = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 5000) AS actual);
SELECT 'one part', '(f <= 5000) - (f < 5000) = (f = 5000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);
SELECT 'one part', 'f = 7000', equal = entered_again, equal < actual, entered_again, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 7000 AND id >= 25000) AS entered_again,
    (SELECT count() FROM t WHERE f = 7000) AS actual);
SELECT 'one part', '(f <= 7000) - (f < 7000) = (f = 7000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);

-- Four parts: the estimator merges their statistics. 7000 is deleted in the first part and tracked from its first row in
-- the others.
TRUNCATE TABLE t;
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 4, 5000, number % 10 < 6 AND (number >= 25000 OR number % 250 = 4), 7000, (number * 7919) % 10000) FROM numbers(0, 25000);
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 4, 5000, number % 10 < 6 AND (number >= 25000 OR number % 250 = 4), 7000, (number * 7919) % 10000) FROM numbers(25000, 25000);
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 4, 5000, number % 10 < 6 AND (number >= 25000 OR number % 250 = 4), 7000, (number * 7919) % 10000) FROM numbers(50000, 25000);
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 4, 5000, number % 10 < 6 AND (number >= 25000 OR number % 250 = 4), 7000, (number * 7919) % 10000) FROM numbers(75000, 25000);
SELECT 'four parts', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'four parts', 'f = 5000', equal = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 5000) AS actual);
SELECT 'four parts', '(f <= 5000) - (f < 5000) = (f = 5000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);
SELECT 'four parts', 'f = 7000', equal = entered_again, equal < actual, entered_again, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 7000 AND id >= 25000) AS entered_again,
    (SELECT count() FROM t WHERE f = 7000) AS actual);
SELECT 'four parts', '(f <= 7000) - (f < 7000) = (f = 7000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);

-- A merge of the four parts merges their statistics the same way.
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;
SELECT 'merged', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'merged', 'f = 5000', equal = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 5000) AS actual);
SELECT 'merged', '(f <= 5000) - (f < 5000) = (f = 5000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);
SELECT 'merged', 'f = 7000', equal = entered_again, equal < actual, entered_again, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal,
    (SELECT count() FROM t WHERE f = 7000 AND id >= 25000) AS entered_again,
    (SELECT count() FROM t WHERE f = 7000) AS actual);
SELECT 'merged', '(f <= 7000) - (f < 7000) = (f = 7000)', abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 7000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);

DROP TABLE t;
DROP TABLE one;
