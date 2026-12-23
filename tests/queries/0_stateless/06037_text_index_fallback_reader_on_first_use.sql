-- Tags: no-parallel-replicas

-- A text index reader builds its fallback path (evaluating the predicate on the column) only when a
-- phrase or LIKE column first needs it. Results must equal a scan whether or not the fallback is used.

SET enable_analyzer = 1;
SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_query_condition_cache = 0;
SET use_text_index_postings_cache = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 1;
SET text_index_hint_max_selectivity = 1.;

DROP TABLE IF EXISTS tab_pfor;
DROP TABLE IF EXISTS tab_none;

CREATE TABLE tab_pfor
(
    id UInt32,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'pfor', index_granularity = 128;

CREATE TABLE tab_none
(
    id UInt32,
    message String,
    INDEX idx(message) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'none', index_granularity = 128;

SYSTEM STOP MERGES tab_pfor;
SYSTEM STOP MERGES tab_none;

-- Two parts each. 'needle haystack' in every 8th row, the same tokens in reverse order in other rows.
INSERT INTO tab_pfor SELECT number, concat(
    multiIf(number % 8 = 0, 'needle haystack', number % 8 = 4, 'haystack needle', 'hay stack'),
    multiIf(number % 3 = 0, ' apple', number % 3 = 1, ' maple', ' pear'))
FROM numbers(2048);
INSERT INTO tab_pfor SELECT number, concat(
    multiIf(number % 8 = 0, 'needle haystack', number % 8 = 4, 'haystack needle', 'hay stack'),
    multiIf(number % 3 = 0, ' apple', number % 3 = 1, ' maple', ' pear'))
FROM numbers(2048, 2048);
INSERT INTO tab_none SELECT id, message FROM tab_pfor WHERE id < 2048;
INSERT INTO tab_none SELECT id, message FROM tab_pfor WHERE id >= 2048;

SELECT 'phrase, served by the index';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') SETTINGS log_comment = '06037_phrase_index';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') SETTINGS use_skip_indexes = 0;

SELECT 'phrase, evaluated on the column because it is not selective enough';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') SETTINGS text_index_hint_max_selectivity = 0., log_comment = '06037_phrase_selectivity';
SELECT count(), sum(id) FROM tab_pfor WHERE id >= 1000 AND hasPhrase(message, 'needle haystack') SETTINGS text_index_hint_max_selectivity = 0., log_comment = '06037_phrase_selectivity_range';
SELECT count(), sum(id) FROM tab_pfor WHERE id >= 1000 AND hasPhrase(message, 'needle haystack') SETTINGS use_skip_indexes = 0;

SELECT 'phrase, evaluated on the column without a posting list codec';
SELECT count(), sum(id) FROM tab_none WHERE hasPhrase(message, 'needle haystack') SETTINGS log_comment = '06037_phrase_no_codec';

SELECT 'LIKE, served by the index';
SELECT count(), sum(id) FROM tab_pfor WHERE message LIKE '%ple%' SETTINGS text_index_like_max_postings_to_read = 100, log_comment = '06037_like_index';
SELECT count(), sum(id) FROM tab_pfor WHERE message LIKE '%ple%' SETTINGS use_skip_indexes = 0;

SELECT 'LIKE, evaluated on the column after the dictionary scan is cut short';
SELECT count(), sum(id) FROM tab_pfor WHERE message LIKE '%ple%' SETTINGS text_index_like_max_postings_to_read = 1, log_comment = '06037_like_overflow';

SELECT 'phrase and LIKE in one reader';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') OR message LIKE '%ple%'
SETTINGS text_index_like_max_postings_to_read = 100, log_comment = '06037_both_index';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') OR message LIKE '%ple%'
SETTINGS text_index_like_max_postings_to_read = 1, log_comment = '06037_both_like_overflow';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') OR message LIKE '%ple%'
SETTINGS text_index_like_max_postings_to_read = 100, text_index_hint_max_selectivity = 0., log_comment = '06037_both_phrase_selectivity';
SELECT count(), sum(id) FROM tab_pfor WHERE hasPhrase(message, 'needle haystack') OR message LIKE '%ple%' SETTINGS use_skip_indexes = 0;

SELECT 'Which queries took the fallback';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexPhraseFallbacks'] > 0, ProfileEvents['TextIndexDiscardPatternScan'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(log_comment, '06037_')
    AND NOT startsWith(log_comment, '06037_text_index_fallback_reader_on_first_use')
ORDER BY log_comment;

DROP TABLE tab_pfor;
DROP TABLE tab_none;
