-- The adaptive aggregator freezes the local hash table of a thread once it reaches the freeze threshold: from
-- then on the table only updates the keys it already holds, and the rows of a key it does not hold are staged
-- as delayed records for the merge. The results stay those of the ordinary GROUP BY, only the data structure
-- differs (see `enable_adaptive_aggregator` and `adaptive_aggregator_freeze_threshold` in src/Core/Settings.cpp).
-- The four shapes below drive the staging of a frozen table: the NULL key of a table without aggregate
-- functions, and the misses of a constant key with a lone `count()`, with a row selection and without
-- aggregate functions.
--
-- The settings are pinned because the runner randomizes them and the queries then stop reaching the frozen
-- kernel: with `optimize_group_by_constant_keys` off the constant key is materialized, with
-- `optimize_aggregation_in_order` on or both two-level thresholds at zero the aggregator refuses the adaptive
-- path, and over the external aggregation threshold the frozen table is written to disk instead.

SET enable_adaptive_aggregator = 1;
SET adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0;
SET adaptive_aggregator_disable_thaw = 1;
SET collect_hash_table_stats_during_aggregation = 0;
SET optimize_group_by_constant_keys = 1, optimize_aggregation_in_order = 0;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- A single Nullable(String) key has no key-only hash table, so a GROUP BY without aggregate functions keeps
-- the ordinary table and the frozen kernel takes the rows of the NULL key into the table's NULL slot. One
-- group per value below 100000 and one group for the NULL key: 100000 % 7 = 5, so the rows v, v + 100000 and
-- v + 200000 of a value fall on three distinct residues modulo 7 and at most one of the three is NULL.
SELECT count(), countIf(k IS NULL)
FROM
(
    SELECT k
    FROM (SELECT if(number % 7 = 0, NULL, toString(number % 100000)) AS k FROM numbers_mt(300000))
    GROUP BY k
)
SETTINGS max_threads = 4, max_block_size = 65505;

-- ARRAY JOIN over empty arrays sends zero-row blocks to the aggregator (as in 05055_group_by_zero_row_block).
-- The first two blocks of 100 numbers carry no row at all, so the local table freezes while it is still empty
-- and the constant key of the blocks that follow is a miss of the frozen table in each of the three shapes.

-- A lone `count()`: the misses of the constant key are staged as one record counting the rows of its block.
SELECT k, count()
FROM
(
    SELECT identity('a') AS k
    FROM (SELECT if(number < 200, emptyArrayUInt8(), [1]) AS arr FROM numbers(400))
    ARRAY JOIN arr
)
GROUP BY k
SETTINGS max_threads = 1, max_block_size = 100;

-- A row selection: `argMax` needs one row of its group, so the misses of the constant key are staged as one
-- record of the best row of their block, which is the row of the largest `t` over the 200 rows that survive.
SELECT k, argMax(v, t)
FROM
(
    SELECT identity('a') AS k, toString(number) AS v, number AS t
    FROM (SELECT number, if(number < 200, emptyArrayUInt8(), [1]) AS arr FROM numbers(400))
    ARRAY JOIN arr
)
GROUP BY k
SETTINGS max_threads = 1, max_block_size = 100, adaptive_aggregator_combine_arg_min_max = 1;

-- No aggregate functions: the record of the constant key carries the key alone. The key is Nullable(String),
-- which keeps the ordinary table as in the first query, and it is not NULL, so it is looked up and missed.
SELECT count()
FROM
(
    SELECT k
    FROM
    (
        SELECT identity(toNullable('a')) AS k
        FROM (SELECT if(number < 200, emptyArrayUInt8(), [1]) AS arr FROM numbers(400))
        ARRAY JOIN arr
    )
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 100;
