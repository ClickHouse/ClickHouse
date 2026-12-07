-- Tags: no-fasttest
-- no-fasttest: 'countmin' sketches need a 3rd party library

-- `histogram(M)` statistics do not answer for a value whose rows are at most the maximum error of the summary of the most
-- common values. Such a value is estimated by `countmin`, also when the column has `uniq_v2`, which the default
-- `auto_statistics_types` adds, and the histogram only caps that estimate. The estimated rows of `t` are read from the plan
-- of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;
-- The rows are inserted into one part.
SET max_insert_threads = 1;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- The default `auto_statistics_types` adds `basic` and `uniq_v2` to both columns. 30% of the rows are 1, the values 100 to
-- 119 have 1% of the rows each, and the other half of the rows are distinct. The summary of `histogram(1)` has 6 values,
-- so it cannot keep all of the 20 values with 1% of the rows, and their rows are at most its maximum error. Spreading the
-- rows that are not 1 over the other distinct values would estimate them with about 1 row each.
CREATE TABLE t (id UInt64, k UInt64, a UInt32 STATISTICS(histogram(1), countmin), b UInt32 STATISTICS(countmin)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t SELECT number, 1, v, v FROM (SELECT number, multiIf(number % 10 < 3, 1, number % 10 < 5, 100 + intDiv(number, 10) % 20, 1000 + number) AS v FROM numbers(100000));

SELECT 'a = 105', estimate BETWEEN actual AND 1.1 * actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a = 105) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a = 105) AS actual);
SELECT 'b = 105', estimate BETWEEN actual AND 1.1 * actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND b = 105) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE b = 105) AS actual);
-- The histogram answers for the most common value.
SELECT 'a = 1', estimate = actual, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a = 1) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a = 1) AS actual);

DROP TABLE t;
DROP TABLE one;
