SET enable_parallel_replicas = 0;
SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET use_text_index_tokens_cache = 0;
SET query_plan_direct_read_from_text_index = 0;
SET query_plan_optimize_count_from_text_index = 0;
SET log_queries = 1;
SET log_profile_events = 1;

CREATE TABLE text_index_token_below_minimum
(
    part UInt8,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, dictionary_block_size = 1)
)
ENGINE = MergeTree
PARTITION BY part
ORDER BY tuple();

-- Each part starts with 'delta'. 'apple' sorts before the first dictionary block in both parts.
INSERT INTO text_index_token_below_minimum VALUES (0, 'delta'), (0, 'echo'), (1, 'delta'), (1, 'foxtrot');

SELECT count() FROM text_index_token_below_minimum
WHERE hasToken(message, 'apple')
SETTINGS log_comment = '06045_below_minimum';

-- A token equal to the minimum still needs the first dictionary block of each part.
SELECT count() FROM text_index_token_below_minimum
WHERE hasToken(message, 'delta')
SETTINGS log_comment = '06045_at_minimum';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['TextIndexReadDictionaryBlocks'] AS dictionary_blocks_read
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06045_below_minimum', '06045_at_minimum')
ORDER BY log_comment;

DROP TABLE text_index_token_below_minimum;
