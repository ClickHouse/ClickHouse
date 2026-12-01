-- `histogram(N, M)` as the only statistics of a column: an untracked value inside the range of the evicted values occurs at
-- most maximum error times, which is at most `2 * rows / (size + 2)`, so its estimate must not exceed that bound, although
-- the default estimate of an equality without statistics is 1% of the rows. The estimated rows of `t` are read from the
-- plan of a join with a one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS t;

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

-- The summary size of `histogram(16, 768)` is 768.
CREATE TABLE t (id UInt64, k UInt64, h UInt32 STATISTICS(histogram(16, 768))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- Half of the rows are 42 and a tenth are 4242. The others are spread over the 4000 values in [1, 9994] whose last digit is
-- between 1 and 4, 20 rows each.
INSERT INTO t SELECT number, 1, multiIf(number % 10 < 5, 42, number % 10 = 5, 4242, (number * 7919) % 10000) FROM numbers(200000);

-- 5005 does not occur, 5001 occurs 20 times.
SELECT 'h = 5005', estimate BETWEEN 1 AND 2 * 200000 / (768 + 2), actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 5005) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE h = 5005) AS actual);
SELECT 'h = 5001', estimate BETWEEN 1 AND 2 * 200000 / (768 + 2), actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 5001) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE h = 5001) AS actual);

DROP TABLE t;
DROP TABLE one;
