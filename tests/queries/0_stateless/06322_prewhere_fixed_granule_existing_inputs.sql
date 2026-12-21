SET enable_analyzer = 1, use_query_cache = 0, use_query_condition_cache = 0, query_plan_direct_read_from_text_index = 1;
SET enable_multiple_prewhere_read_steps = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, max_threads = 1;

CREATE TABLE fixed_granules
(
    id UInt32 CODEC(NONE),
    body String,
    INDEX words body TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO fixed_granules SELECT number, if(number % 2 = 0, 'hit', 'miss') FROM numbers(8199);

-- The text index supplies the filter, including the last seven rows. The next step needs no new inputs.
SELECT count(), sum(id), max(id) FROM fixed_granules PREWHERE hasToken(body, 'hit')
SETTINGS max_block_size = 1024, log_queries = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0,
    log_comment = 'fixed_granules_filter';

-- Allow one byte for the filter and four for id per input row. Reading body would exceed this bound.
SYSTEM FLUSH LOGS query_log;
SELECT read_bytes <= 8199 * (1 + 4)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'fixed_granules_filter' AND event_time >= now() - 60
ORDER BY event_time_microseconds DESC LIMIT 1;

-- A physical column requested by the query must still be read.
SELECT count(), sum(id), sum(length(body)) FROM fixed_granules PREWHERE hasToken(body, 'hit')
SETTINGS enable_multiple_prewhere_read_steps = 0;

DROP TABLE fixed_granules;
