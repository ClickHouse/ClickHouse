-- Tags: no-parallel-replicas
-- no-parallel-replicas: the profile events are checked via the query log of the initiator.

-- The step budget of the generic exclusion search over the text index may only change which granules
-- are read, never the query results: ranges that were not fully analyzed are accepted as a whole and
-- filtered on read.

DROP TABLE IF EXISTS t_text_index_exclusion_steps;

CREATE TABLE t_text_index_exclusion_steps
(
    id UInt64,
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8;

-- The token 'needle' is localized in a few rows far apart, so the exclusion search has to descend
-- into several distant subranges. The token 'common' is in every row, the token 'absent' in none.
INSERT INTO t_text_index_exclusion_steps
SELECT number, concat('common word', toString(number), if(number IN (10, 4096, 9990), ' needle', ''))
FROM numbers(10000);

OPTIMIZE TABLE t_text_index_exclusion_steps FINAL;

-- The exclusion search over the text index runs only at index-analysis time.
SET use_skip_indexes_on_data_read = 0;
SET query_plan_direct_read_from_text_index = 0;
-- The query condition cache would pre-split the ranges for repetitions of the same predicate and
-- change the number of search steps.
SET use_query_condition_cache = 0;

-- The first SELECT is the ground truth without skip indexes. Comments are not placed between the
-- echoed queries because a leading comment becomes part of the query text in the query log and
-- would break the query matching below.

-- { echoOn }

SET merge_tree_coarse_index_granularity = 8;

SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS use_skip_indexes = 0;

SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 15;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 100000;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0;

SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 15, merge_tree_coarse_index_granularity = 2;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 15, merge_tree_coarse_index_granularity = 64;

SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'absent')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'absent')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0;

SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'common')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1;
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'common')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0;

-- { echoOff }

SYSTEM FLUSH LOGS query_log;

-- For each query above, in execution order: was the exclusion search over the text index used, and
-- did it hit the step budget? A budget too small for a matching token must hit the limit; a search
-- with an unlimited budget or over a token absent from the part must not. Without a budget, a single
-- text search takes its marks from the posting list and the search is not used.
SELECT
    ProfileEvents['TextIndexGenericExclusionSearchAlgorithm'] > 0,
    ProfileEvents['TextIndexGenericExclusionSearchStepLimitReached'] > 0,
    ProfileEvents['TextIndexMarksFromPostingListsAlgorithm'] > 0
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND query LIKE 'SELECT count(), sum(id) FROM t_text_index_exclusion_steps%'
ORDER BY event_time_microseconds;

-- The marks selected from the posting list (no budget) are the marks the search selects (a budget it
-- never reaches), and so are the results. The marks of 'needle' are 1, 512 and 1248, so the gap between
-- the first two is 510 marks: 4072 rows for seek (509 marks) must not merge them, 4080 (510 marks) must.
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND id % 2 = 0
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_1_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND id % 2 = 0
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_1_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasAllTokens(s, 'common needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_2_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasAllTokens(s, 'common needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_2_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND (id < 100 OR id > 9000)
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_3_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND (id < 100 OR id > 9000)
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_3_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s LIKE '%word77%'
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_4_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s LIKE '%word77%'
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_4_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s = 'common word10 needle'
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_5_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s = 'common word10 needle'
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_5_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasAnyTokens(s, 'needle absent')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_6_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasAnyTokens(s, 'needle absent')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_6_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, merge_tree_min_rows_for_seek = 4072, log_comment = '04549_marks_7_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, merge_tree_min_rows_for_seek = 4072, log_comment = '04549_marks_7_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, merge_tree_min_rows_for_seek = 4080, log_comment = '04549_marks_8_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, merge_tree_min_rows_for_seek = 4080, log_comment = '04549_marks_8_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND hasToken(s, 'common')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_9_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND hasToken(s, 'common')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_9_search';
-- An `IN` is one search per element, so it keeps the search, except with the `array` tokenizer, which folds it into
-- one `hasAnyTokens` search over the union of the elements and so takes the posting list.
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s IN ('common word10 needle', 'common word4096 needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_10_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE s IN ('common word10 needle', 'common word4096 needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_10_search';

DROP TABLE IF EXISTS t_text_index_marks_array;

CREATE TABLE t_text_index_marks_array
(
    id UInt64,
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = array)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8;

INSERT INTO t_text_index_marks_array
SELECT number, if(number IN (10, 4096, 9990), 'needle', concat('word', toString(number)))
FROM numbers(10000);

OPTIMIZE TABLE t_text_index_marks_array FINAL;

SELECT count(), sum(id) FROM t_text_index_marks_array WHERE s IN ('needle', 'word77')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_11_postings';
SELECT count(), sum(id) FROM t_text_index_marks_array WHERE s IN ('needle', 'word77')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_11_search';

-- The `keyValuePairs` tokenizer folds `m['key'] IN (...)` into one search the same way.
DROP TABLE IF EXISTS t_text_index_marks_map;

CREATE TABLE t_text_index_marks_map
(
    id UInt64,
    m Map(String, String),
    INDEX idx_m (m) TYPE text(tokenizer = 'keyValuePairs')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8;

INSERT INTO t_text_index_marks_map
SELECT number, map('k', if(number IN (10, 4096, 9990), 'needle', concat('word', toString(number))))
FROM numbers(10000);

OPTIMIZE TABLE t_text_index_marks_map FINAL;

SELECT count(), sum(id) FROM t_text_index_marks_map WHERE m['k'] IN ('needle', 'word77')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_12_postings';
SELECT count(), sum(id) FROM t_text_index_marks_map WHERE m['k'] IN ('needle', 'word77')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_12_search';

-- With positions, `hasPhrase` is a text search of its own kind. The 'beta alpha' rows have both tokens but not the phrase.
DROP TABLE IF EXISTS t_text_index_marks_phrase;

CREATE TABLE t_text_index_marks_phrase
(
    id UInt64,
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8, allow_experimental_text_index_phrase_search = 1;

INSERT INTO t_text_index_marks_phrase
SELECT number, concat('common word', toString(number), multiIf(number IN (10, 4096, 9990), ' alpha beta', number IN (20, 5000), ' beta alpha', ''))
FROM numbers(10000);

OPTIMIZE TABLE t_text_index_marks_phrase FINAL;

SELECT count(), sum(id) FROM t_text_index_marks_phrase WHERE hasPhrase(s, 'alpha beta')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_13_postings';
SELECT count(), sum(id) FROM t_text_index_marks_phrase WHERE hasPhrase(s, 'alpha beta')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_13_search';

-- A text search under NOT cannot remove a mark, so only the other text search counts.
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND NOT hasToken(s, 'word10')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_14_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE hasToken(s, 'needle') AND NOT hasToken(s, 'word10')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_14_search';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE NOT hasToken(s, 'word4096') AND hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 0, log_comment = '04549_marks_15_postings';
SELECT count(), sum(id) FROM t_text_index_exclusion_steps WHERE NOT hasToken(s, 'word4096') AND hasToken(s, 'needle')
SETTINGS merge_tree_generic_exclusion_search_max_steps = 1000000000, log_comment = '04549_marks_15_search';

SYSTEM FLUSH LOGS query_log;

SELECT
    toUInt32(extract(log_comment, '^04549_marks_(\\d+)_')) AS c,
    uniqExact(ProfileEvents['SelectedMarks']) = 1,
    count()
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE '04549_marks_%'
GROUP BY c
ORDER BY c;

-- Which algorithm selected the marks of each query above: the posting list without a budget when only one text search
-- can make the filter true, the search otherwise (a budget, two such text searches, or an IN with one search per element).
SELECT
    toUInt32(extract(log_comment, '^04549_marks_(\\d+)_')) AS c,
    extract(log_comment, '_(postings|search)$') AS side,
    ProfileEvents['TextIndexMarksFromPostingListsAlgorithm'] > 0,
    ProfileEvents['TextIndexGenericExclusionSearchAlgorithm'] > 0
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE '04549_marks_%'
ORDER BY c, side;

DROP TABLE t_text_index_exclusion_steps;
DROP TABLE t_text_index_marks_array;
DROP TABLE t_text_index_marks_map;
DROP TABLE t_text_index_marks_phrase;
