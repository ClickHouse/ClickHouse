SET enable_analyzer = 1, analyzer_inline_views = 0, parallel_replicas_plan_based = 0;
SET max_threads = 1, max_block_size = 100, use_query_cache = 0, query_cache_tag = '06297_view_overflow';
SET query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;

CREATE OR REPLACE VIEW v_06297 AS SELECT number FROM numbers(10000);

-- The read limit reaches the separately planned view even though the subquery overrides it.
SELECT * FROM
(
    SELECT sum(number) FROM v_06297
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break';

-- Changing the view makes a hit distinguishable from a fresh execution.
CREATE OR REPLACE VIEW v_06297 AS SELECT toUInt64(42) AS number;
SELECT * FROM
(
    SELECT sum(number) FROM v_06297
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
)
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break';

SELECT * FROM
(
    SELECT sum(number) FROM v_06297
    SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'
);

DROP VIEW v_06297;
