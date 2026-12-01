-- The summary of the most common values of `histogram(M)` statistics, merged from four parts of skewed data: the counter
-- of a tracked value underestimates its rows by at most the maximum error, which is at most `2 * rows / (size + 2)`, and
-- every value with more rows than that is tracked. A large summary estimates the frequent values with less than a tenth of
-- the error of a small one, and ranges better. A value with half of the rows is estimated within 1% of the rows, and for an
-- untracked value, `uniq` spreads the rows that are not frequent values over the other distinct values. The estimated rows
-- of a table are read from the plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS source;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS estimates;
DROP TABLE IF EXISTS heavy;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- Zipf-like with exponent 1.1 over 20000 ranks: rank r has the value `r * 7919 % 100003`, the 12 most common values have
-- between 11% and 1% of the rows.
CREATE VIEW source AS SELECT number AS id, 1 AS k, v AS large, v AS small
FROM (SELECT number, (toUInt64(floor(pow(1 - (cityHash64(number, 2) % 1000000) / 1000000 * (1 - pow(20000, -0.1)), -10))) * 7919) % 100003 AS v FROM numbers(200000));

-- The summary sizes are 384 and 6.
CREATE TABLE t (id UInt64, k UInt64, large UInt32 STATISTICS(histogram(256)), small UInt32 STATISTICS(histogram(1))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES t;
INSERT INTO t SELECT * FROM source WHERE id < 50000;
INSERT INTO t SELECT * FROM source WHERE id >= 50000 AND id < 100000;
INSERT INTO t SELECT * FROM source WHERE id >= 100000 AND id < 150000;
INSERT INTO t SELECT * FROM source WHERE id >= 150000;
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;

CREATE TABLE estimates (kind String, cond String, estimate Nullable(Int64), actual Int64) ENGINE = Memory;

INSERT INTO estimates SELECT 'equal', 'large = 7919',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 7919) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 7919);
INSERT INTO estimates SELECT 'equal', 'large = 15838',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 15838) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 15838);
INSERT INTO estimates SELECT 'equal', 'large = 23757',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 23757) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 23757);
INSERT INTO estimates SELECT 'equal', 'large = 31676',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 31676) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 31676);
INSERT INTO estimates SELECT 'equal', 'large = 39595',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 39595) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 39595);
INSERT INTO estimates SELECT 'equal', 'large = 47514',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 47514) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 47514);
INSERT INTO estimates SELECT 'equal', 'large = 55433',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 55433) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 55433);
INSERT INTO estimates SELECT 'equal', 'large = 63352',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 63352) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 63352);
INSERT INTO estimates SELECT 'equal', 'large = 71271',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 71271) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 71271);
INSERT INTO estimates SELECT 'equal', 'large = 79190',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 79190) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 79190);
INSERT INTO estimates SELECT 'equal', 'large = 87109',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 87109) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 87109);
INSERT INTO estimates SELECT 'equal', 'large = 95028',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large = 95028) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large = 95028);
INSERT INTO estimates SELECT 'equal', 'small = 7919',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 7919) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 7919);
INSERT INTO estimates SELECT 'equal', 'small = 15838',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 15838) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 15838);
INSERT INTO estimates SELECT 'equal', 'small = 23757',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 23757) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 23757);
INSERT INTO estimates SELECT 'equal', 'small = 31676',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 31676) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 31676);
INSERT INTO estimates SELECT 'equal', 'small = 39595',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 39595) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 39595);
INSERT INTO estimates SELECT 'equal', 'small = 47514',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 47514) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 47514);
INSERT INTO estimates SELECT 'equal', 'small = 55433',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 55433) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 55433);
INSERT INTO estimates SELECT 'equal', 'small = 63352',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 63352) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 63352);
INSERT INTO estimates SELECT 'equal', 'small = 71271',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 71271) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 71271);
INSERT INTO estimates SELECT 'equal', 'small = 79190',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 79190) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 79190);
INSERT INTO estimates SELECT 'equal', 'small = 87109',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 87109) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 87109);
INSERT INTO estimates SELECT 'equal', 'small = 95028',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small = 95028) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small = 95028);
INSERT INTO estimates SELECT 'range', 'large <= 997',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 997) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 997);
INSERT INTO estimates SELECT 'range', 'large <= 9970',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 9970) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 9970);
INSERT INTO estimates SELECT 'range', 'large <= 19940',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 19940) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 19940);
INSERT INTO estimates SELECT 'range', 'large <= 29910',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 29910) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 29910);
INSERT INTO estimates SELECT 'range', 'large <= 49850',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 49850) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 49850);
INSERT INTO estimates SELECT 'range', 'large <= 69790',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 69790) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 69790);
INSERT INTO estimates SELECT 'range', 'large <= 89730',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 89730) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 89730);
INSERT INTO estimates SELECT 'range', 'large <= 99700',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND large <= 99700) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE large <= 99700);
INSERT INTO estimates SELECT 'range', 'small <= 997',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 997) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 997);
INSERT INTO estimates SELECT 'range', 'small <= 9970',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 9970) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 9970);
INSERT INTO estimates SELECT 'range', 'small <= 19940',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 19940) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 19940);
INSERT INTO estimates SELECT 'range', 'small <= 29910',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 29910) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 29910);
INSERT INTO estimates SELECT 'range', 'small <= 49850',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 49850) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 49850);
INSERT INTO estimates SELECT 'range', 'small <= 69790',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 69790) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 69790);
INSERT INTO estimates SELECT 'range', 'small <= 89730',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 89730) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 89730);
INSERT INTO estimates SELECT 'range', 'small <= 99700',
    toInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND small <= 99700) WHERE explain LIKE '%⋈%' LIMIT 1)),
    (SELECT count() FROM t WHERE small <= 99700);

SELECT 'Every condition is estimated', count(estimate) = count() FROM estimates;
SELECT 'The 12 most common values, within the maximum error of the large summary';
SELECT cond, abs(estimate - actual) <= 2 * 200000 / (384 + 2) FROM estimates WHERE kind = 'equal' AND startsWith(cond, 'large') ORDER BY actual DESC;
SELECT 'The large summary is more accurate than the small one';
SELECT kind, sumIf(abs(estimate - actual), startsWith(cond, 'large')) < 0.1 * sumIf(abs(estimate - actual), startsWith(cond, 'small'))
FROM estimates WHERE kind = 'equal' GROUP BY kind;
SELECT kind, sumIf(abs(estimate - actual), startsWith(cond, 'large')) < sumIf(abs(estimate - actual), startsWith(cond, 'small'))
FROM estimates WHERE kind = 'range' GROUP BY kind;

SELECT 'Most common value';
-- Half of the rows are 0, the others are the distinct even numbers below 100000 in `d`, and the 5000 even values in
-- [2, 10000], 10 rows each, in `u` and `v`. The summary of `histogram(16)` has 24 values, so it evicts most of the
-- other values, but it tracks 0.
CREATE TABLE heavy (id UInt64, k UInt64, d Float64 STATISTICS(histogram(16)), u Float64 STATISTICS(histogram(16), uniq), v Float64 STATISTICS(histogram(16), uniq_v2)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO heavy SELECT number, 1, if(number % 2 = 1, 0, number), r, r FROM (SELECT number, if(number % 2 = 1, 0, intDiv(number, 2) % 5000 * 2 + 2) AS r FROM numbers(100000));

SELECT 'd = 0', abs(estimate - actual) <= 0.01 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND d = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE d = 0) AS actual);
SELECT 'u = 0', abs(estimate - actual) <= 0.01 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND u = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE u = 0) AS actual);
SELECT 'v = 0', abs(estimate - actual) <= 0.01 * 100000 FROM (SELECT
    toInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND v = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE v = 0) AS actual);

SELECT 'Untracked values with uniq';
-- The 50000 rows that are not 0 over the other 5000 distinct values: 10 rows each. 5002 occurs 10 times, 5001 does not occur.
SELECT 'u = 5002', estimate BETWEEN 9 AND 11, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND u = 5002) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE u = 5002) AS actual);
SELECT 'u = 5001', estimate BETWEEN 9 AND 11, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND u = 5001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE u = 5001) AS actual);
SELECT 'v = 5002', estimate BETWEEN 9 AND 11, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND v = 5002) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE v = 5002) AS actual);
SELECT 'v = 5001', estimate BETWEEN 9 AND 11, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 'heavy\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM heavy, one WHERE heavy.k = one.k AND v = 5001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM heavy WHERE v = 5001) AS actual);

DROP TABLE t;
DROP TABLE heavy;
DROP TABLE estimates;
DROP TABLE source;
DROP TABLE one;
