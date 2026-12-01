-- `histogram(N, M)` statistics with a heavy value inside a dense tail: the rows of the heavy value that the summary evicted
-- and the t-digest keeps at exactly that value are counted at the value by range estimates, like by its equality
-- estimate, instead of being spread over a bucket. A range that ends just before the value and a range that ends at the
-- value are both estimated within 1% of the rows, and `<=` and `<` differ by the estimate of `=`. The estimated rows of
-- `t` are read from the plan of a join with a one-row table.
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

-- The summary of `histogram(64, 6)` has 6 values, so it evicts many rows of the heavy value. `f` is a `Float64` column, so
-- `f < 5000` is not estimated as `f <= 4999`.
CREATE TABLE t (id UInt64, k UInt64, f Float64 STATISTICS(histogram(64, 6))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- Half of the rows are 5000. The others are spread over the 5000 values in [1, 9995] whose last digit is between 1 and 5,
-- 10 rows each.
INSERT INTO t SELECT number, 1, if(number % 10 < 5, 5000, (number * 7919) % 10000) FROM numbers(100000);

SELECT 'f < 5000', abs(estimate - actual) <= 0.01 * 100000, actual FROM (SELECT
    toInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE f < 5000) AS actual);
SELECT 'f <= 5000', abs(estimate - actual) <= 0.01 * 100000, actual FROM (SELECT
    toInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE f <= 5000) AS actual);
-- The estimates in the plan are rounded.
SELECT '(f <= 5000) - (f < 5000) = (f = 5000)', equal > 0 AND abs(less_or_equal - less - equal) <= 1 FROM (SELECT
    toInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f <= 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less_or_equal,
    toInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f < 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS less,
    toInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND f = 5000) WHERE explain LIKE '%⋈%' LIMIT 1)) AS equal);

DROP TABLE t;
DROP TABLE one;
