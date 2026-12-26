-- The shared kept-keys cutoff of the trivial `GROUP BY ... LIMIT n` optimization: with aggregate
-- functions in the projection, once one aggregating stream exceeds `n` keys, a single shared set of
-- exactly `n` kept keys is frozen and every stream is restricted to it, so the query returns `n`
-- groups whose aggregate values stay exact (docs/en/operations/settings/settings.md,
-- `optimize_trivial_group_by_limit_query`; the protocol is `ManyAggregatedData::SharedKeptKeys`).
-- Each query below freezes the kept keys at a different point of the stream life cycle. The result
-- asserted is the same in both: 100 groups, none of them with an empty aggregate state.

-- The cutoff freezes while the other streams are waiting for data. `bitXor(number, 0)` is `number`
-- for a reader but opaque to the range extraction of `system.numbers`, so the four million rows
-- before and after the 1000 new keys are really generated and really filtered out: by the time the
-- block of new keys crosses the cap, every other stream has consumed everything it was given, and it
-- gets nothing more, so the streams discover the frozen kept keys when they finish.
SELECT count(), min(c) > 0
FROM
(
    SELECT if(number < 200000, number % 10, number) AS k, count() AS c
    FROM numbers_mt(8201000)
    WHERE (bitXor(number, 0) < 200000) OR ((bitXor(number, 0) >= 4200000) AND (bitXor(number, 0) < 4201000))
    GROUP BY k
    LIMIT 100
)
SETTINGS max_threads = 8, max_block_size = 8192, optimize_trivial_group_by_limit_query = 1,
    enable_group_by_top_k_optimization = 0, max_rows_to_group_by = 0, group_by_overflow_mode = 'any',
    exact_rows_before_limit = 0, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0,
    enable_memory_bound_merging_of_aggregation_results = 0;

-- The cutoff freezes after the other streams have finished. Only the last of the nine blocks carries
-- new keys (100000 of them), so the stream that takes it crosses the cap long after the streams of
-- the eight blocks of `number % 10` have reached the merge barrier with their own keys; the merge
-- preparation restricts their tables to the kept keys.
SELECT count(), min(c) > 0
FROM
(
    SELECT if(number < 800000, number % 10, number) AS k, count() AS c
    FROM numbers_mt(900000)
    GROUP BY k
    LIMIT 100
)
SETTINGS max_threads = 8, max_block_size = 100000, optimize_trivial_group_by_limit_query = 1,
    enable_group_by_top_k_optimization = 0, max_rows_to_group_by = 0, group_by_overflow_mode = 'any',
    exact_rows_before_limit = 0, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0,
    enable_memory_bound_merging_of_aggregation_results = 0;

-- The same block layout without the cap, aggregated externally: only the stream of the last block
-- reaches the two-level threshold and spills, so the tables of the eight streams that finished
-- before the spill are flushed by the merge preparation of the external merge. The aggregation stays
-- exact: every distinct key is returned once and every row is counted.
SELECT count(), sum(c)
FROM
(
    SELECT if(number < 800000, number % 10, number) AS k, count() AS c
    FROM numbers_mt(900000)
    GROUP BY k
)
SETTINGS max_threads = 8, max_block_size = 100000, group_by_two_level_threshold = 1000,
    group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 1,
    max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 0,
    enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0,
    enable_memory_bound_merging_of_aggregation_results = 0;
