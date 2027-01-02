-- A NULL key is one group of its own: for grouping, ClickHouse interprets NULL as a value and
-- NULL == NULL (docs/reference/statements/select/group-by.mdx, "NULL Processing"), so a GROUP BY
-- over a Nullable key returns one row for all the rows whose key is NULL, and an aggregate function
-- of that row aggregates exactly those rows.
--
-- The adaptive aggregator freezes each thread's local hash table and stages the keys the frozen
-- table does not hold (enable_adaptive_aggregator, adaptive_aggregator_freeze_threshold:
-- src/Core/Settings.cpp). With the threshold at 0 the table freezes at the first row of the first
-- block, so a NULL key that arrives after it is served by the frozen kernel, which has to fill the
-- slot of the NULL key itself - with aggregate functions and without them.

SET enable_adaptive_aggregator = 1,
    adaptive_aggregator_freeze_threshold = 0,
    adaptive_aggregator_disable_thaw = 1,
    collect_hash_table_stats_during_aggregation = 0,
    max_block_size = 8192,
    max_threads = 4,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0;

-- GROUP BY without aggregate functions. The key is NULL for the rows with `number % 1024 = 1`,
-- never for the first row of a block (`number % 1024 = 0` there), so no thread holds the NULL key
-- when its table freezes. 997 string keys, every residue of 997 reached by a row that is not
-- `number % 1024 = 1`, and the NULL group: 998 groups, one of them NULL.
SELECT count(), countIf(k IS NULL)
FROM
(
    SELECT if(number % 1024 = 1, NULL, toString(number % 997)) AS k
    FROM numbers_mt(200000)
    GROUP BY k
);

-- The same grouping with an aggregate function: the NULL group holds the 196 rows with
-- `number % 1024 = 1` (1, 1025, ..., 199681), whose sum is 196 + 1024 * (195 * 196 / 2) = 19568836.
SELECT sum(number)
FROM
(
    SELECT number, if(number % 1024 = 1, NULL, toString(number % 997)) AS k
    FROM numbers_mt(200000)
)
GROUP BY k
HAVING k IS NULL;
