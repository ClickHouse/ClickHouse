-- The finalization of `min`, `max`, `any` and `anyLast` inserts into the result of every group the value of that group's
-- own state, also for the `String` values kept outside the state. `s` starts with the padded `number`, so its extreme
-- is the one of the row with the extreme `number`, and `t` is the same in all rows of a group. A result taken from
-- another place is counted as a mismatch. The two-level and external cases disable the adaptive aggregator, which keeps
-- a table with so few keys single-level.

CREATE VIEW mismatches AS
SELECT count(), countIf(a1 != concat(leftPad(toString(mn), 6, '0'), repeat('x', mn % 100))), countIf(a2 != concat(leftPad(toString(mx), 6, '0'), repeat('x', mx % 100))),
    countIf(a3 != concat(toString(k), repeat('y', k % 100))), countIf(a4 != concat(toString(k), repeat('y', k % 100))),
    countIf(a5 != concat(leftPad(toString(mi), 6, '0'), repeat('x', mi % 100)))
FROM
(
    SELECT k, min(s) AS a1, max(s) AS a2, any(t) AS a3, anyLast(t) AS a4, minIf(s, number % 2) AS a5,
        min(number) AS mn, max(number) AS mx, minIf(number, number % 2) AS mi
    FROM
    (
        SELECT number, number % {groups:UInt64} AS k, concat(leftPad(toString(number), 6, '0'), repeat('x', number % 100)) AS s,
            concat(toString(k), repeat('y', k % 100)) AS t
        FROM numbers_mt(30021)
    )
    GROUP BY k
    SETTINGS optimize_aggregators_of_group_by_keys = 0
);

-- Many blocks of places, the last one shorter than the prefetch distances.
SELECT * FROM mismatches(groups = 10007) SETTINGS max_block_size = 1000;
-- Fewer places than the prefetch distances.
SELECT * FROM mismatches(groups = 7);
-- Just above the larger prefetch distance.
SELECT * FROM mismatches(groups = 33);
-- Two-level hash table.
SELECT * FROM mismatches(groups = 10007)
SETTINGS max_threads = 2, max_block_size = 1000, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
-- External aggregation: the states are written to disk and merged back.
SELECT * FROM mismatches(groups = 10007)
SETTINGS max_block_size = 16000, enable_adaptive_aggregator = 0, max_bytes_before_external_group_by = 1, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

-- The rank of a top-K reads the results of the states without destroying them. It needs a two-level table, which a `UInt16` key does not get.
SELECT arrayMap(x -> substring(x, 61), arraySort(groupArray(r)))
FROM (SELECT toUInt64(number % 10007) AS k, max(concat(repeat('x', 60), leftPad(toString(number), 6, '0'))) AS r FROM numbers_mt(30021) GROUP BY k ORDER BY r DESC LIMIT 3)
SETTINGS max_threads = 2, max_block_size = 1000, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

DROP VIEW mismatches;
