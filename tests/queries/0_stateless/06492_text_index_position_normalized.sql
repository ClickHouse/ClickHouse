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
    (9, '[ЁЛКАМИ]'), (10, '[ёлками]'), (11, '\xC2ERROR-42'), (12, 'café');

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
SELECT count() FROM tab WHERE position(raw, 'ERROR-42') > 0
    SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0; -- { serverError INDEX_NOT_USED }

-- Three Cyrillic letters occupy six bytes but fall short of four code points.
SELECT count() FROM tab WHERE position(raw, 'ЁЛК') > 0; -- { serverError INDEX_NOT_USED }
SELECT count() FROM tab WHERE position(raw, 'café') > 0; -- { serverError INDEX_NOT_USED }
SELECT count() FROM tab WHERE position(raw, 'ERROR-42') > 0
    SETTINGS use_text_index_for_normalized_substring_search = 0; -- { serverError INDEX_NOT_USED }

DROP TABLE tab;
