-- Tags: long, no-parallel-replicas
-- `hasAnyTokenLike`, `hasAllTokenLike` and `hasAnyTokenRegexp` give the same result for any settings and for several text indexes on one column.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET query_plan_text_index_add_hint = 1;

SELECT '-- the result does not depend on settings';

CREATE TABLE tab_array
(
    id UInt32,
    tag String,
    INDEX idx(tag) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_array SELECT number, if(number < 8, 'env:prod-eu', 'env:dev') FROM numbers(64);

SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%');
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:prod%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%');
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(tag, \'prod%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'prod%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu');
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(tag, \'env:%-eu\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, 'env:%-eu') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-');
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenRegexp(tag, \'^env:[a-z]+-\')', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, '^env:[a-z]+-') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%');
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(tag, \'%\')', count() FROM tab_array WHERE hasAnyTokenLike(tag, '%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%');
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_skip_indexes = 0;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'NOT hasAnyTokenLike(tag, \'env:prod%\')', count() FROM tab_array WHERE NOT hasAnyTokenLike(tag, 'env:prod%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']);
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(tag, [\'env:prod%\', \'x%\'])', count() FROM tab_array WHERE hasAnyTokenLike(tag, ['env:prod%', 'x%']) SETTINGS query_plan_text_index_add_hint = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']);
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS use_skip_indexes = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAllTokenLike(tag, [\'env:%\', \'%-eu\'])', count() FROM tab_array WHERE hasAllTokenLike(tag, ['env:%', '%-eu']) SETTINGS query_plan_text_index_add_hint = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']);
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenRegexp(tag, [\'^env:[a-z]+-\', \'zzz\'])', count() FROM tab_array WHERE hasAnyTokenRegexp(tag, ['^env:[a-z]+-', 'zzz']) SETTINGS query_plan_text_index_add_hint = 0;

DROP TABLE tab_array;

CREATE TABLE tab_lower
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_lower SELECT number, if(number < 8, 'Charged', 'other') FROM numbers(64);

SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%');
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'Charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C');
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenRegexp(msg, \'^C\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^C') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c');
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenRegexp(msg, \'^c\')', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^c') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%');
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'CHARG%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%');
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%');
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'%\')', count() FROM tab_lower WHERE hasAnyTokenLike(msg, '%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%');
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_lower WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_postings_to_read = 0;
-- Also in the SELECT list.
SELECT countIf(hasAnyTokenLike(msg, 'Charg%')), countIf(hasAnyTokenLike(msg, 'charg%')) FROM tab_lower;
SELECT countIf(hasAnyTokenLike(msg, 'Charg%')), countIf(hasAnyTokenLike(msg, 'charg%')) FROM tab_lower SETTINGS use_skip_indexes = 0;

DROP TABLE tab_lower;

CREATE TABLE tab_nullable
(
    id UInt32,
    msg Nullable(String),
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_nullable SELECT number, if(number % 3 = 0, NULL, if(number < 8, 'charged', 'other')) FROM numbers(64);

SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%');
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%');
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'NOT hasAnyTokenLike(msg, \'charg%\')', count() FROM tab_nullable WHERE NOT hasAnyTokenLike(msg, 'charg%') SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAnyTokenLike(msg, \'charg%\') IS NULL', count() FROM tab_nullable WHERE hasAnyTokenLike(msg, 'charg%') IS NULL SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']);
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_skip_indexes = 0;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS text_index_like_max_postings_to_read = 0;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']);
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_skip_indexes = 0;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'NOT hasAllTokenLike(msg, [\'charg%\', \'%ed\'])', count() FROM tab_nullable WHERE NOT hasAllTokenLike(msg, ['charg%', '%ed']) SETTINGS text_index_like_max_postings_to_read = 0;
-- A NULL row stays NULL inside `isNull` and `ifNull`.
SELECT 'isNull(hasAnyTokenLike(msg, \'charg%\'))', count() FROM tab_nullable WHERE isNull(hasAnyTokenLike(msg, 'charg%'));
SELECT 'isNull(hasAnyTokenLike(msg, \'charg%\'))', count() FROM tab_nullable WHERE isNull(hasAnyTokenLike(msg, 'charg%')) SETTINGS use_skip_indexes = 0;
SELECT 'ifNull(hasAnyTokenLike(msg, \'charg%\'), 1)', count() FROM tab_nullable WHERE ifNull(hasAnyTokenLike(msg, 'charg%'), 1);
SELECT 'ifNull(hasAnyTokenLike(msg, \'charg%\'), 1)', count() FROM tab_nullable WHERE ifNull(hasAnyTokenLike(msg, 'charg%'), 1) SETTINGS use_skip_indexes = 0;
SELECT 'isNull(hasAllTokenLike(msg, [\'charg%\', \'%ed\']))', count() FROM tab_nullable WHERE isNull(hasAllTokenLike(msg, ['charg%', '%ed']));
SELECT 'isNull(hasAllTokenLike(msg, [\'charg%\', \'%ed\']))', count() FROM tab_nullable WHERE isNull(hasAllTokenLike(msg, ['charg%', '%ed'])) SETTINGS use_skip_indexes = 0;

DROP TABLE tab_nullable;

SELECT '-- several text indexes on one expression must give the function the same tokenizer';

-- A column has at most one text index.
CREATE TABLE tab_two (id UInt32, msg String, INDEX idx_a(msg) TYPE text(tokenizer = splitByNonAlpha), INDEX idx_b(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(msg))) ENGINE = MergeTree ORDER BY id; -- { serverError BAD_ARGUMENTS }

-- Two differently written expressions can be the same indexed expression (`tag != ''` is `notEmpty(tag)`).
-- With different tokenizers the function throws, unless the tokenizer argument picks one index.
CREATE TABLE tab_tokenizers
(
    id UInt32,
    tag String,
    INDEX idx_a(if(tag != '', tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_b(if(notEmpty(tag), tag, 'none')) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

CREATE TABLE tab_tokenizers_swapped
(
    id UInt32,
    tag String,
    INDEX idx_b(if(tag != '', tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_a(if(notEmpty(tag), tag, 'none')) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_tokenizers SELECT number, if(number < 8, 'env:prod-eu', 'env:dev') FROM numbers(64);
INSERT INTO tab_tokenizers_swapped SELECT * FROM tab_tokenizers;

SELECT count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS use_skip_indexes = 0; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS query_plan_direct_read_from_text_index = 0; -- { serverError BAD_ARGUMENTS }
SELECT countIf(hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%')) FROM tab_tokenizers; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:%'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers WHERE hasAnyTokenRegexp(if(notEmpty(tag), tag, 'none'), '^env'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers WHERE hasAllTokenLike(if(notEmpty(tag), tag, 'none'), ['env:%', '%eu']); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS use_skip_indexes = 0; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS query_plan_direct_read_from_text_index = 0; -- { serverError BAD_ARGUMENTS }
SELECT countIf(hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%')) FROM tab_tokenizers_swapped; -- { serverError BAD_ARGUMENTS }

SELECT 'array', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'array');
SELECT 'array', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'array', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'array') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'array', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'array');
SELECT 'array', count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'array');
SELECT 'array', count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'splitByNonAlpha');
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'splitByNonAlpha') SETTINGS use_skip_indexes = 0;
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'splitByNonAlpha') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'splitByNonAlpha');
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%', 'splitByNonAlpha');
SELECT 'splitByNonAlpha', count() FROM tab_tokenizers_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%', 'splitByNonAlpha') SETTINGS use_skip_indexes = 0;

DROP TABLE tab_tokenizers;
DROP TABLE tab_tokenizers_swapped;

-- Same tokenizer, one index has a lower preprocessor, which the functions apply: the indexes define them differently, so they throw.
-- The tokenizer argument applies no preprocessor, so the index without one answers by direct read.
CREATE TABLE tab_preprocessors
(
    id UInt32,
    msg String,
    INDEX idx_a(if(msg != '', msg, 'none')) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1,
    INDEX idx_b(if(notEmpty(msg), msg, 'none')) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(if(notEmpty(msg), msg, 'none'))) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

CREATE TABLE tab_preprocessors_swapped
(
    id UInt32,
    msg String,
    INDEX idx_b(if(msg != '', msg, 'none')) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1,
    INDEX idx_a(if(notEmpty(msg), msg, 'none')) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(if(notEmpty(msg), msg, 'none'))) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_preprocessors SELECT number, multiIf(number < 8, 'Charged', number < 16, 'charged', 'other') FROM numbers(64);
INSERT INTO tab_preprocessors_swapped SELECT * FROM tab_preprocessors;

SELECT count() FROM tab_preprocessors WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_preprocessors WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%') SETTINGS use_skip_indexes = 0; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_preprocessors WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%') SETTINGS query_plan_direct_read_from_text_index = 0; -- { serverError BAD_ARGUMENTS }
SELECT countIf(hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%')) FROM tab_preprocessors; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_preprocessors_swapped WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%'); -- { serverError BAD_ARGUMENTS }
SELECT countIf(hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%')) FROM tab_preprocessors_swapped; -- { serverError BAD_ARGUMENTS }
SELECT 'hasAnyTokenLike', count() FROM tab_preprocessors WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%', 'splitByNonAlpha');
SELECT 'hasAnyTokenLike', count() FROM tab_preprocessors WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%', 'splitByNonAlpha') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike', count() FROM tab_preprocessors_swapped WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%', 'splitByNonAlpha');
SELECT 'hasAnyTokenLike', countIf(hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%', 'splitByNonAlpha')) FROM tab_preprocessors_swapped;
SELECT count() FROM tab_preprocessors WHERE hasAnyTokenRegexp(if(notEmpty(msg), msg, 'none'), '^C'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM tab_preprocessors_swapped WHERE hasAnyTokenRegexp(if(notEmpty(msg), msg, 'none'), '^C') SETTINGS use_skip_indexes = 0; -- { serverError BAD_ARGUMENTS }
SELECT 'hasAnyTokenRegexp', count() FROM tab_preprocessors WHERE hasAnyTokenRegexp(if(notEmpty(msg), msg, 'none'), '^C', 'splitByNonAlpha');
SELECT 'hasAnyTokenRegexp', count() FROM tab_preprocessors_swapped WHERE hasAnyTokenRegexp(if(notEmpty(msg), msg, 'none'), '^C', 'splitByNonAlpha') SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokenLike', countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasAnyTokenLike(%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_preprocessors_swapped WHERE hasAnyTokenLike(if(notEmpty(msg), msg, 'none'), 'Charg%', 'splitByNonAlpha'));


DROP TABLE tab_preprocessors;
DROP TABLE tab_preprocessors_swapped;

-- The indexes agree, so the first one by name serves the function.
CREATE TABLE tab_agree
(
    id UInt32,
    tag String,
    INDEX idx_a(if(tag != '', tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_b(if(notEmpty(tag), tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

CREATE TABLE tab_agree_swapped
(
    id UInt32,
    tag String,
    INDEX idx_b(if(tag != '', tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_a(if(notEmpty(tag), tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_agree SELECT number, if(number < 8, 'env:prod-eu', 'env:dev') FROM numbers(64);
INSERT INTO tab_agree_swapped SELECT * FROM tab_agree;

SELECT 'env:prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%');
SELECT 'env:prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%') SETTINGS use_skip_indexes = 0;
SELECT 'env:prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'env:prod', countIf(hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%')) FROM tab_agree;
SELECT 'prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%');
SELECT 'prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS use_skip_indexes = 0;
SELECT 'prod', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'prod', countIf(hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%')) FROM tab_agree;
SELECT 'env:prod', count() FROM tab_agree_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%');
SELECT 'env:prod', count() FROM tab_agree_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%') SETTINGS use_skip_indexes = 0;
SELECT 'prod', count() FROM tab_agree_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%');
SELECT 'prod', count() FROM tab_agree_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'prod%') SETTINGS use_skip_indexes = 0;
SELECT 'env:prod array', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), ['env:prod%', 'zzz%']);
SELECT 'env:prod array', count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), ['env:prod%', 'zzz%']) SETTINGS use_skip_indexes = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%')) WHERE explain LIKE '%Granules:%';
SELECT 'direct read by idx_a', countIf(explain LIKE '%\_\_text\_index\_idx\_a\_hasAnyTokenLike%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_b\_%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_agree WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%'));
SELECT 'direct read by idx_a', countIf(explain LIKE '%\_\_text\_index\_idx\_a\_hasAnyTokenLike%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_b\_%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_agree_swapped WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%'));

DROP TABLE tab_agree;
DROP TABLE tab_agree_swapped;

-- An unmaterialized or ignored index does not take the function from a sibling that can be read directly.
CREATE TABLE tab_sibling
(
    id UInt32,
    tag String,
    INDEX idx_b(if(notEmpty(tag), tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab_sibling SELECT number, if(number < 8, 'env:prod-eu', 'env:dev') FROM numbers(64);
ALTER TABLE tab_sibling ADD INDEX idx_a(if(tag != '', tag, 'none')) TYPE text(tokenizer = array) GRANULARITY 1;

SELECT 'unmaterialized idx_a', count() FROM tab_sibling WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%');
SELECT 'unmaterialized idx_a', countIf(explain LIKE '%\_\_text\_index\_idx\_b\_hasAnyTokenLike%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_a\_%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_sibling WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%'));

ALTER TABLE tab_sibling MATERIALIZE INDEX idx_a SETTINGS mutations_sync = 2;

SELECT 'ignored idx_a', count() FROM tab_sibling WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%') SETTINGS ignore_data_skipping_indices = 'idx_a';
SELECT 'ignored idx_a', countIf(explain LIKE '%\_\_text\_index\_idx\_b\_hasAnyTokenLike%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_a\_%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_sibling WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%') SETTINGS ignore_data_skipping_indices = 'idx_a');
SELECT 'materialized idx_a', countIf(explain LIKE '%\_\_text\_index\_idx\_a\_hasAnyTokenLike%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_b\_%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_sibling WHERE hasAnyTokenLike(if(notEmpty(tag), tag, 'none'), 'env:prod%'));

DROP TABLE tab_sibling;
