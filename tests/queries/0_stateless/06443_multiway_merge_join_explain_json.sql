-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: with parallel replicas the plan has no MultiwayMergeJoin step.

-- A chain of `full_sorting_merge` inner joins on one key runs as a single MultiwayMergeJoin step.
-- `EXPLAIN json = 1, actions = 1` writes the actions of every step into the JSON document
-- (docs/reference/statements/explain.mdx, EXPLAIN PLAN: "With actions = 1, added keys depend on
-- step type"; `json = 1` does not enable `actions`, so the option is given explicitly).
-- For this step the added keys are the join type, the number of inputs, the join key names of
-- every input and, with `query_plan_join_shard_by_pk_ranges = 1`, the primary key sharding pairs.
-- The optimizer decides in which order the inputs are given to the step, so the key list of the
-- inputs is compared as a set; the sharding pairs are in the order of the primary key prefix.
-- Every case cuts the keys of that one node out of the document: they are the text between
-- `"Node Type": "MultiwayMergeJoin"` and the `"Plans"` of the same node, so wrapping that text
-- in braces after a dummy first key gives a JSON object again, and the keys are decoded from it.
-- The plain text form of the same step is checked by 05858_multiway_merge_join.

DROP TABLE IF EXISTS mj_a, mj_b, mj_c, mj_p, mj_q, mj_r;

-- Two parts per table, with different part borders, so that the sharding splits them into layers.
CREATE TABLE mj_a (k UInt64, pa UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE mj_b (k UInt64, pb UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE mj_c (k UInt64, pc UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO mj_a SELECT number, number + 1 FROM numbers(0, 100);
INSERT INTO mj_a SELECT number, number + 1 FROM numbers(100, 100);
INSERT INTO mj_b SELECT number, number + 2 FROM numbers(0, 150);
INSERT INTO mj_b SELECT number, number + 2 FROM numbers(150, 50);
INSERT INTO mj_c SELECT number, number + 3 FROM numbers(0, 60);
INSERT INTO mj_c SELECT number, number + 3 FROM numbers(60, 140);

CREATE TABLE mj_p (g UInt32, h UInt64, pp UInt64) ENGINE = MergeTree ORDER BY (g, h);
CREATE TABLE mj_q (g UInt32, h UInt64, pq UInt64) ENGINE = MergeTree ORDER BY (g, h);
CREATE TABLE mj_r (g UInt32, h UInt64, pr UInt64) ENGINE = MergeTree ORDER BY (g, h);
INSERT INTO mj_p SELECT number % 10, intDiv(number, 10), number FROM numbers(0, 100);
INSERT INTO mj_p SELECT number % 10, intDiv(number, 10), number FROM numbers(100, 100);
INSERT INTO mj_q SELECT number % 10, intDiv(number, 10), number FROM numbers(0, 120);
INSERT INTO mj_q SELECT number % 10, intDiv(number, 10), number FROM numbers(120, 80);
INSERT INTO mj_r SELECT number % 10, intDiv(number, 10), number FROM numbers(0, 50);
INSERT INTO mj_r SELECT number % 10, intDiv(number, 10), number FROM numbers(50, 150);

SELECT '1. one key column: type, inputs, keys, sharding';
SELECT
    JSONExtractString(node, 'Type') AS type,
    JSONExtractUInt(node, 'Inputs') AS inputs,
    arraySort(JSONExtract(node, 'Keys', 'Array(Array(String))')) AS keys,
    JSONExtract(node, 'Sharding', 'Array(Array(String))') AS sharding
FROM (
    SELECT '{"_":0' || replaceRegexpOne(splitByString('"Plans"',
        splitByString('"Node Type": "MultiwayMergeJoin"', explain)[2])[1], ',\\s*$', '') || '}' AS node
    FROM (
        EXPLAIN json = 1, actions = 1
        SELECT sum(cityHash64(k, pa, pb, pc)) FROM mj_a JOIN mj_b USING (k) JOIN mj_c USING (k)
        SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
            query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1,
            optimize_sorting_by_input_stream_properties = 1, query_plan_read_in_order_through_join = 1,
            query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0,
            query_plan_join_swap_table = 'auto', max_rows_in_set_to_optimize_join = 0, max_threads = 4
    )
);

SELECT '2. two key columns: every input has both, the sharding has both';
SELECT
    JSONExtractString(node, 'Type') AS type,
    JSONExtractUInt(node, 'Inputs') AS inputs,
    arraySort(JSONExtract(node, 'Keys', 'Array(Array(String))')) AS keys,
    JSONExtract(node, 'Sharding', 'Array(Array(String))') AS sharding
FROM (
    SELECT '{"_":0' || replaceRegexpOne(splitByString('"Plans"',
        splitByString('"Node Type": "MultiwayMergeJoin"', explain)[2])[1], ',\\s*$', '') || '}' AS node
    FROM (
        EXPLAIN json = 1, actions = 1
        SELECT sum(cityHash64(mj_p.g, mj_p.h, pp, pq, pr)) FROM mj_p
            JOIN mj_q ON mj_p.g = mj_q.g AND mj_p.h = mj_q.h
            JOIN mj_r ON mj_q.g = mj_r.g AND mj_q.h = mj_r.h
        SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
            query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1,
            optimize_sorting_by_input_stream_properties = 1, query_plan_read_in_order_through_join = 1,
            query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0,
            query_plan_join_swap_table = 'auto', max_rows_in_set_to_optimize_join = 0, max_threads = 4
    )
);

SELECT '3. sharding off: the step has no Sharding key';
SELECT
    JSONExtractString(node, 'Type') AS type,
    JSONExtractUInt(node, 'Inputs') AS inputs,
    arraySort(JSONExtract(node, 'Keys', 'Array(Array(String))')) AS keys,
    JSONHas(node, 'Sharding') AS has_sharding
FROM (
    SELECT '{"_":0' || replaceRegexpOne(splitByString('"Plans"',
        splitByString('"Node Type": "MultiwayMergeJoin"', explain)[2])[1], ',\\s*$', '') || '}' AS node
    FROM (
        EXPLAIN json = 1, actions = 1
        SELECT sum(cityHash64(k, pa, pb, pc)) FROM mj_a JOIN mj_b USING (k) JOIN mj_c USING (k)
        SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
            query_plan_join_shard_by_pk_ranges = 0, optimize_read_in_order = 1,
            optimize_sorting_by_input_stream_properties = 1, query_plan_read_in_order_through_join = 1,
            query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0,
            query_plan_join_swap_table = 'auto', max_rows_in_set_to_optimize_join = 0, max_threads = 4
    )
);

SELECT '4. the described join returns the same rows with and without the sharding';
SELECT count(), sum(cityHash64(k, pa, pb, pc)) FROM mj_a JOIN mj_b USING (k) JOIN mj_c USING (k)
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
    query_plan_join_shard_by_pk_ranges = 1, max_rows_in_set_to_optimize_join = 0, max_threads = 4;
SELECT count(), sum(cityHash64(k, pa, pb, pc)) FROM mj_a JOIN mj_b USING (k) JOIN mj_c USING (k)
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
    query_plan_join_shard_by_pk_ranges = 0, max_rows_in_set_to_optimize_join = 0, max_threads = 4;
SELECT count(), sum(cityHash64(mj_p.g, mj_p.h, pp, pq, pr)) FROM mj_p
    JOIN mj_q ON mj_p.g = mj_q.g AND mj_p.h = mj_q.h JOIN mj_r ON mj_q.g = mj_r.g AND mj_q.h = mj_r.h
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
    query_plan_join_shard_by_pk_ranges = 1, max_rows_in_set_to_optimize_join = 0, max_threads = 4;
SELECT count(), sum(cityHash64(mj_p.g, mj_p.h, pp, pq, pr)) FROM mj_p
    JOIN mj_q ON mj_p.g = mj_q.g AND mj_p.h = mj_q.h JOIN mj_r ON mj_q.g = mj_r.g AND mj_q.h = mj_r.h
SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_multiway_merge = 1,
    query_plan_join_shard_by_pk_ranges = 0, max_rows_in_set_to_optimize_join = 0, max_threads = 4;

DROP TABLE mj_a, mj_b, mj_c, mj_p, mj_q, mj_r;
