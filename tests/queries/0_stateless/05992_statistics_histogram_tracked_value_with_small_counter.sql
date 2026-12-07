-- `histogram(M)` statistics: a tracked value whose counter plus purged rows are at most the maximum error of the summary
-- is not certainly frequent, because the summary can have forgotten rows of it. It is estimated like an untracked value,
-- within the bounds of its rows that the summary guarantees, instead of by its counter. `h` has only the histogram, so
-- these values get the default estimate of 1% of the rows, capped at their counter plus the maximum error, and untracked
-- values the same estimate, capped at the maximum error. `hu` also has `uniq_v2`, which spreads the rows that are not
-- certainly frequent over the other distinct values. The estimated rows of `t` are read from the plan of a join with a
-- one-row table.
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

-- The summary of `histogram(1)` has 6 values. `h` and `hu` cycle through the 300 values from 0 to 299 in 60012 rows, so
-- the values 150 to 161 have 201 rows and the others 200.
CREATE TABLE t (id UInt64, k UInt64, h UInt32 STATISTICS(histogram(1)), hu UInt32 STATISTICS(histogram(1), uniq_v2))
ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';

-- One part: the summary counts all 300 values exactly, and the purge when the statistic is written subtracts the counter of
-- the 7th most common value, 201, from all counters. That deletes all of them, and the maximum error is 201.
INSERT INTO t SELECT number, 1, (number + 150) % 300 AS x, x FROM numbers(60012);
SELECT 'one part', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'one part', 0, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 0) AS actual);
SELECT 'one part', 143, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 143) AS actual);
SELECT 'one part', 150, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 150) AS actual);
SELECT 'one part', 158, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 158) AS actual);
SELECT 'one part', 159, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 159) AS actual);
SELECT 'one part', 161, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 161) AS actual);
SELECT 'one part', 299, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 299) AS actual);

-- Four parts of 15003 rows: in each, three values have 51 rows and the others 50, so each summary keeps these three
-- values with a counter of 1 and 50 purged rows, and has the maximum error 50. The estimator merges the summaries in the
-- order of the parts: after two parts, six values are tracked with 51 guaranteed rows, below the maximum error 100; the
-- third part brings three more, and the purge deletes all nine. The merged summary keeps 159, 160 and 161 of the last
-- part with a counter of 1 and 50 purged rows, and the maximum error is 201, but each of them has 201 rows.
TRUNCATE TABLE t;
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number, 1, (number + 150) % 300 AS x, x FROM numbers(0, 15003);
INSERT INTO t SELECT number, 1, (number + 150) % 300 AS x, x FROM numbers(15003, 15003);
INSERT INTO t SELECT number, 1, (number + 150) % 300 AS x, x FROM numbers(30006, 15003);
INSERT INTO t SELECT number, 1, (number + 150) % 300 AS x, x FROM numbers(45009, 15003);
SELECT 'four parts', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'four parts', 0, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 0) AS actual);
SELECT 'four parts', 143, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 143) AS actual);
SELECT 'four parts', 150, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 150) AS actual);
SELECT 'four parts', 158, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 158) AS actual);
SELECT 'four parts', 159, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 159) AS actual);
SELECT 'four parts', 161, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 161) AS actual);
SELECT 'four parts', 299, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 299) AS actual);

-- A merge of the four parts merges their summaries the same way.
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;
SELECT 'merged', 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
SELECT 'merged', 0, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 0) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 0) AS actual);
SELECT 'merged', 143, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 143) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 143) AS actual);
SELECT 'merged', 150, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 150) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 150) AS actual);
SELECT 'merged', 158, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 158) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 158) AS actual);
SELECT 'merged', 159, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 159) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 159) AS actual);
SELECT 'merged', 161, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 161) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 161) AS actual);
SELECT 'merged', 299, h_estimate, abs(hu_estimate - actual) <= actual / 10, actual FROM (SELECT
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND h = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS h_estimate,
    toUInt64OrZero((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND hu = 299) WHERE explain LIKE '%⋈%' LIMIT 1)) AS hu_estimate,
    (SELECT count() FROM t WHERE h = 299) AS actual);

DROP TABLE t;
DROP TABLE one;
