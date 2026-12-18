-- GROUP BY a single LowCardinality(Nullable(String)) key that runs into max_rows_to_group_by with
-- group_by_overflow_mode = 'any'. Past the limit the hash table takes no new keys: every row of a
-- later block is looked up by its dictionary position instead of being inserted, the NULL position
-- is answered without a lookup, and a position that repeats inside one block is answered from the
-- per-block cache of the previous lookup.
-- Expected behaviour: docs/concepts/features/configuration/settings/query-complexity.mdx,
-- `group_by_overflow_mode` = 'any': "continue aggregation for the keys that got into the set, but do
-- not add new keys to the set".
--
-- max_threads = 1 and max_block_size = 10 make numbers(30) three blocks of ten rows, so which keys
-- got into the set is deterministic. The first block inserts the six keys 'a', NULL, 'b', 'c', '8'
-- and '9' and then exceeds the limit, so of the second and the third block only the rows of those
-- six keys are aggregated; the rows of the new keys '18', '19', '28' and '29' are dropped.

-- Every key is its own group while the limit is off.
SELECT k, sum(number)
FROM
(
    SELECT
        CAST(multiIf(number % 10 < 3, 'a', number % 10 < 5, NULL, number % 10 = 5, 'b', number % 10 < 8, 'c', toString(number)), 'LowCardinality(Nullable(String))') AS k,
        number
    FROM numbers(30)
)
GROUP BY k
ORDER BY k
SETTINGS max_threads = 1, max_block_size = 10, max_rows_to_group_by = 0;

SELECT '--- overflow_mode any ---';

-- The six keys of the first block keep collecting the rows of the later blocks; '18', '19', '28'
-- and '29' are first seen after the limit and contribute nothing.
SELECT k, sum(number)
FROM
(
    SELECT
        CAST(multiIf(number % 10 < 3, 'a', number % 10 < 5, NULL, number % 10 = 5, 'b', number % 10 < 8, 'c', toString(number)), 'LowCardinality(Nullable(String))') AS k,
        number
    FROM numbers(30)
)
GROUP BY k
ORDER BY k
SETTINGS max_threads = 1, max_block_size = 10, max_rows_to_group_by = 1, group_by_overflow_mode = 'any';
