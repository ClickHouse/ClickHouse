-- Tags: no-parallel-replicas
-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0); query_plan_optimize_join_order_limit=(1, None); use_statistics=(1, None); materialize_statistics_on_insert=(1, None); use_hash_table_stats_for_join_reordering=(0, 0)

-- An equality on a column with `tdigest` and `uniq_v2` statistics and fewer than 2048 distinct values was estimated by the
-- rows of the t-digest centroids at exactly the value. A value with few rows has no centroid of its own, so it got 0 rows,
-- and the join order optimizer took the relation for empty. The t-digest now only bounds the estimate.

SET min_marks_per_part_to_load_statistics = 0;

CREATE TABLE t_uniform (id UInt64, x UInt32 STATISTICS(tdigest, uniq_v2)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
CREATE TABLE t_skewed (id UInt64, x UInt32 STATISTICS(tdigest, uniq_v2)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
CREATE TABLE t_dim (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';

-- 1000 values with about 200 rows each.
INSERT INTO t_uniform SELECT number, cityHash64(number) % 1000 FROM numbers(200000);
-- 0, 1, 2 and 3 with 90%, 9%, 0.9% and 0.1% of the rows.
INSERT INTO t_skewed SELECT number, multiIf(cityHash64(number) % 1000 < 900, 0, cityHash64(number) % 1000 < 990, 1, cityHash64(number) % 1000 < 999, 2, 3) FROM numbers(200000);
INSERT INTO t_dim VALUES (1);

-- Every value is estimated within a factor of two, also the values in the middle, which have no centroids of their own.
SELECT 't_uniform', 0, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 0) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 0) AS actual);
SELECT 't_uniform', 13, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 13) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 13) AS actual);
SELECT 't_uniform', 100, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 100) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 100) AS actual);
SELECT 't_uniform', 250, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 250) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 250) AS actual);
SELECT 't_uniform', 500, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 500) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 500) AS actual);
SELECT 't_uniform', 750, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 750) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 750) AS actual);
SELECT 't_uniform', 900, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 900) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 900) AS actual);
SELECT 't_uniform', 988, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 988) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 988) AS actual);
SELECT 't_uniform', 999, estimate BETWEEN actual / 2 AND actual * 2 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_uniform\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_uniform INNER JOIN t_dim ON t_uniform.id = t_dim.k WHERE t_uniform.x = 999) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_uniform WHERE x = 999) AS actual);

-- The frequent values keep the number of rows of their centroids, within 10%, and a value above the maximum gets no rows.
SELECT 't_skewed', 0, estimate BETWEEN actual * 0.9 AND actual * 1.1 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_skewed\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_skewed INNER JOIN t_dim ON t_skewed.id = t_dim.k WHERE t_skewed.x = 0) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_skewed WHERE x = 0) AS actual);
SELECT 't_skewed', 1, estimate BETWEEN actual * 0.9 AND actual * 1.1 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_skewed\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_skewed INNER JOIN t_dim ON t_skewed.id = t_dim.k WHERE t_skewed.x = 1) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_skewed WHERE x = 1) AS actual);
SELECT 't_skewed', 2, estimate BETWEEN actual * 0.9 AND actual * 1.1 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_skewed\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_skewed INNER JOIN t_dim ON t_skewed.id = t_dim.k WHERE t_skewed.x = 2) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_skewed WHERE x = 2) AS actual);
SELECT 't_skewed', 3, estimate BETWEEN actual * 0.9 AND actual * 1.1 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_skewed\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_skewed INNER JOIN t_dim ON t_skewed.id = t_dim.k WHERE t_skewed.x = 3) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_skewed WHERE x = 3) AS actual);
SELECT 't_skewed', 5, actual = 0 AND estimate < 10 FROM (SELECT
    (SELECT toUInt64OrZero(extract(explain, 't_skewed\\[(\\d+)\\]')) FROM (EXPLAIN PLAN keep_logical_steps = 1
        SELECT count() FROM t_skewed INNER JOIN t_dim ON t_skewed.id = t_dim.k WHERE t_skewed.x = 5) WHERE explain LIKE '%Join:%' LIMIT 1) AS estimate,
    (SELECT count() FROM t_skewed WHERE x = 5) AS actual);

DROP TABLE t_uniform;
DROP TABLE t_skewed;
DROP TABLE t_dim;
