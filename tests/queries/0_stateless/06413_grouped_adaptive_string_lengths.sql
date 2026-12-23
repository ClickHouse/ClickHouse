DROP TABLE IF EXISTS grouped_lengths;

-- The projection needs a local read. Keep the aggregate functions separate so each gets its own state.
SET enable_parallel_replicas = 0, serialize_query_plan = 0, optimize_aggregation_in_order = 0;
SET optimize_use_projections = 1, optimize_min_max_from_files = 1, optimize_functions_to_subcolumns = 1;
SET optimize_syntax_fuse_functions = 0, use_query_condition_cache = 0, force_primary_key_reverse_order = 0;

CREATE TABLE grouped_lengths (p UInt8, k UInt64, s String)
ENGINE = MergeTree PARTITION BY p ORDER BY k
SETTINGS index_granularity = 4, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1,
    serialization_info_version = 'with_types', string_serialization_version = 'adaptive';

-- In the first part, granule [8, 12) straddles keys 0 and 1. Its rows must combine with totals
-- from complete granules. Key 0 also occurs in the second part, where every string is longer.
-- Key 2 has only empty strings and must disappear when `notEmpty` filters them out.
INSERT INTO grouped_lengths
SELECT number DIV 30 AS p, (number % 30) DIV 10 AS k,
       multiIf(p = 1, 'abcde', k = 2 OR number % 3 = 0, '', 'abc')
FROM numbers(40);

SET optimize_use_implicit_projections = 0;
SELECT k, sum(s.size), avg(s.size), sumCount(s.size), count()
FROM grouped_lengths GROUP BY k ORDER BY k;
SELECT k, sum(s.size), avg(s.size), sumCount(s.size), count()
FROM grouped_lengths WHERE notEmpty(s) GROUP BY k ORDER BY k;

-- Require the projection on both reads so an ordinary scan cannot pass the comparison on its own.
SET optimize_use_implicit_projections = 1, force_optimize_projection_name = '_string_length_projection';
SELECT k, sum(s.size), avg(s.size), sumCount(s.size), count()
FROM grouped_lengths GROUP BY k ORDER BY k;
SELECT k, sum(s.size), avg(s.size), sumCount(s.size), count()
FROM grouped_lengths WHERE notEmpty(s) GROUP BY k ORDER BY k;

DROP TABLE grouped_lengths;
