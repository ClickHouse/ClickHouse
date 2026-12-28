-- Tags: no-fasttest
-- The preprocessor uses `lowerUTF8`, which requires ICU.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;
SET text_index_hint_max_selectivity = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET text_index_like_min_pattern_length = 4;
SET use_text_index_for_normalized_substring_search = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    raw String,
    INDEX idx(raw) TYPE text(
        tokenizer = splitByString([' ']),
        preprocessor = replaceRegexpAll(lowerUTF8(raw), '[^\\p{L}\\p{N}]+', ' '))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO tab VALUES
    (1, 'ERROR-42'), (2, 'MYERROR-420'), (3, 'error-42'), (4, 'ERROR/42'), (5, 'MYERRORS'),
    (6, 'job[OK]done'), (7, 'job(OK)done'), (8, 'job[ok]done'),
    (9, '[ЁЛКАМИ]'), (10, '[ёлками]'), (11, '\xC2ERROR-42'), (12, 'café'),
    (13, 'Вход«Админ»выполнен'), (14, '«админ»'), (15, '«Администратор»'), (16, '«СуперАдмин»'), (17, ' Админ '),
    (18, '«_АдМин42_\t»'), (19, '«админ42»');

-- The needle also occurs inside longer words and after a malformed UTF-8 leading byte.
SELECT 'no index', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'ERROR-42') > 0 SETTINGS use_skip_indexes = 0;
SELECT 'opt out', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'ERROR-42') > 0
    SETTINGS use_text_index_for_normalized_substring_search = 0;

SET force_data_skipping_indices = 'idx';

-- Normalization loses case and punctuation, so even a direct read must still check `position`.
SELECT 'suffix', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'ERROR-42') > 0;
SELECT 'count', count() FROM tab WHERE 0 < position(raw, 'ERROR-42');
SELECT 'infix', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'ERROR') > 0;

-- One row per granule. Only the two case variants should need a byte comparison.
SELECT 'prefix', arraySort(groupArray(id)) FROM tab WHERE position(raw, '[ЁЛКА') > 0 SETTINGS max_rows_to_read = 2;

-- The separators bound a whole token, even below the minimum length for a dictionary scan.
SELECT 'whole token', arraySort(groupArray(id)) FROM tab WHERE position(raw, '[OK]') > 0
    SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0, max_rows_to_read = 3;
-- A guillemet proves a boundary even at the start or end of the needle.
SELECT 'quoted', arraySort(groupArray(id)) FROM tab WHERE position(raw, '«Админ»') > 0
    SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0, max_rows_to_read = 3;
-- Consecutive ASCII and multibyte separators preserve both boundaries.
SELECT 'mixed separators', arraySort(groupArray(id)) FROM tab WHERE position(raw, '«_АдМин42_\t»') > 0
    SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0, max_rows_to_read = 2;
SELECT 'left', arraySort(groupArray(id)) FROM tab WHERE position(raw, '«Админ') > 0;
SELECT 'right', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'Админ»') > 0;
SELECT count() FROM tab WHERE position(raw, '«»') > 0; -- { serverError INDEX_NOT_USED }
SELECT count() FROM tab WHERE position(raw, '“Админ”') > 0; -- { serverError INDEX_NOT_USED }

SELECT count() FROM tab WHERE position(raw, 'ERROR-42') > 0
    SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0; -- { serverError INDEX_NOT_USED }

-- Three Cyrillic letters occupy six bytes but fall short of four code points.
SELECT count() FROM tab WHERE position(raw, 'ЁЛК') > 0; -- { serverError INDEX_NOT_USED }
SELECT count() FROM tab WHERE position(raw, 'café') > 0; -- { serverError INDEX_NOT_USED }
SELECT count() FROM tab WHERE position(raw, 'ERROR-42') > 0
    SETTINGS use_text_index_for_normalized_substring_search = 0; -- { serverError INDEX_NOT_USED }

DROP TABLE tab;

-- The literal token occurs in no marks, in all marks, or in just the first and last marks.
-- Each part also contains one longer token matching the needle in a middle mark.
CREATE TABLE tab
(
    id UInt32,
    raw String,
    INDEX idx(raw) TYPE text(
        tokenizer = splitByString([' ']),
        dictionary_block_size = 128, posting_list_block_size = 1024,
        preprocessor = replaceRegexpAll(lowerUTF8(raw), '[^\\p{L}\\p{N}]+', ' '))
)
ENGINE = MergeTree
PARTITION BY intDiv(id, 8192)
ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = 0;

INSERT INTO tab SELECT number AS id, concat('req', toString(id), ' ',
    multiIf(id % 8192 = 4096, 'zzERROR-42 zzsessionX',
            intDiv(id, 8192) = 1 AND id % 1024 < 8, 'error SESSION',
            id BETWEEN 16384 AND 16415 OR id >= 24544, 'error SESSION',
            'other'))
FROM numbers(24576)
SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;

-- Keep the counters on the server that runs the test.
SET enable_parallel_replicas = 0, use_skip_indexes_on_data_read = 0;
SELECT 'parts suffix', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'ERROR-42') > 0 SETTINGS log_comment = '06492_suffix';
SELECT 'parts infix', arraySort(groupArray(id)) FROM tab WHERE position(raw, 'session') > 0 SETTINGS log_comment = '06492_infix';

-- Read 1 + 8 + 3 marks. Only the second part can stop after the literal's dictionary
-- block. In the other two parts the scan must examine all 65 blocks.
SET force_data_skipping_indices = DEFAULT;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['SelectedMarks'], ProfileEvents['TextIndexReadDictionaryBlocks']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment IN ('06492_infix', '06492_suffix')
    AND event_date >= yesterday() AND event_time >= now() - 600
ORDER BY log_comment;

DROP TABLE tab;
