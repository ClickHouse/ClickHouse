-- Tags: no-parallel-replicas
-- `ReadFromTextIndexCount` reads the dictionaries of the parts while the pipeline is built. They give the counts of one token
-- and of a phrase of one term, and the counts of the tokens with one block of postings each. The rows of the other parts are
-- divided into slices of whole windows of the cursors (65536 rows) claimed by all streams, so a large part is not counted by
-- a single stream, and the pipeline is wide only if there are postings to read.
-- The counts and the read rows must match the normal read path.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET make_distributed_plan = 0;
SET serialize_query_plan = 0;
SET text_index_posting_list_apply_mode = 'lazy';
SET max_rows_to_group_by = 0;
-- The granules pruned by the query condition cache entries of the previous queries disable the optimization.
SET use_query_condition_cache = 0;
-- `max_rows_to_read` with `read_overflow_mode = 'throw'` disables `use_skip_indexes_on_data_read`.
SET max_rows_to_read = 0;
-- Keep the rows of `edge` at the beginnings of the slices.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_none;
DROP TABLE IF EXISTS tab_many_parts;
DROP TABLE IF EXISTS tab_phrase;
DROP TABLE IF EXISTS tab_phrase_one_block;

CREATE TABLE tab
(
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', posting_list_block_size = 1000) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

-- With 8 streams the large part has 5 slices of 131072 rows, and with 4 streams 3 slices of 262144 rows:
-- `edge` is in the first rows of each of them, `tail` only in the last one,
-- `needle` and `pin` are in a few granules of the first and the second slice of 262144 rows,
-- `needle` and `rare` have one block of postings each.
INSERT INTO tab SELECT number, concat(
    'every',
    if(number % 2 = 0, ' half', ''),
    if(number % 3 = 0, ' third', ''),
    if(number % 7 = 0, ' seventh', ''),
    if(number % 131072 < 1000, ' edge', ''),
    if(number >= 550000, ' tail', ''),
    if(number < 1000, ' needle', ''),
    if(number >= 300000 AND number < 310000, ' pin', ''),
    if(number % 1000 = 0, ' rare', ''))
FROM numbers(600000);

OPTIMIZE TABLE tab FINAL;
SYSTEM STOP MERGES tab;

-- The analysis folds the postings of `needle` and `rare` for the whole part, so the part is not split.
SELECT 'one part';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab WHERE hasAllTokens(text, ['needle', 'rare']) SETTINGS max_threads = 8)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'all folded', count() FROM tab WHERE hasAllTokens(text, ['needle', 'rare']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'any folded', count() FROM tab WHERE hasAnyTokens(text, ['needle', 'rare']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;

-- The part is split into 5 slices, and each of them decodes the compressed postings of `third` in its rows.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab WHERE hasAllTokens(text, ['third', 'rare']) SETTINGS max_threads = 8)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['third', 'rare']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['third', 'rare']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'normal read all', count() FROM tab WHERE hasAllTokens(text, ['third', 'rare']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'normal read any', count() FROM tab WHERE hasAnyTokens(text, ['third', 'rare']) SETTINGS query_plan_optimize_count_from_text_index = 0;

INSERT INTO tab SELECT 600000 + number, concat('every', if(number % 2 = 0, ' half', ''), if(number % 5 = 0, ' third', ''))
FROM numbers(30000);

SELECT count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;

-- The large part has 5 slices and the small one has one, so all six slices are counted in parallel.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 8)
WHERE explain LIKE '%TextIndexCount%';

-- The large part has 3 slices.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';

-- A count of one token is given by the dictionaries of the parts.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab WHERE hasToken(text, 'third') SETTINGS max_threads = 8)
WHERE explain LIKE '%TextIndexCount%';

-- One stream counts each part whole.
SELECT 'max_threads = 1';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1;
SELECT 'all edge', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['seventh', 'tail']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1;

SELECT 'max_threads = 4';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all leapfrog', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_postings_intersection_algorithm = 'leapfrog';
SELECT 'all bruteforce', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_postings_intersection_algorithm = 'bruteforce';
SELECT 'all edge', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all edge leapfrog', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_postings_intersection_algorithm = 'leapfrog';
SELECT 'all tail', count() FROM tab WHERE hasAllTokens(text, ['third', 'tail']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['seventh', 'tail']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'any edge', count() FROM tab WHERE hasAnyTokens(text, ['edge', 'tail']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;

SELECT 'max_threads = 8';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_all_sliced';
SELECT 'all edge', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'all tail', count() FROM tab WHERE hasAllTokens(text, ['third', 'tail']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['seventh', 'tail']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'any edge', count() FROM tab WHERE hasAnyTokens(text, ['edge', 'tail']) SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;
SELECT 'single token', count() FROM tab WHERE hasToken(text, 'third') SETTINGS max_threads = 8, query_plan_optimize_count_from_text_index = 1;

SELECT 'normal read';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'all edge', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'all tail', count() FROM tab WHERE hasAllTokens(text, ['third', 'tail']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['seventh', 'tail']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'any edge', count() FROM tab WHERE hasAnyTokens(text, ['edge', 'tail']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'single token', count() FROM tab WHERE hasToken(text, 'third') SETTINGS query_plan_optimize_count_from_text_index = 0;

-- The index prunes granules by the rows of `needle` and `pin` at plan time, so the small part is skipped and the large part
-- is selected partially: the rows of the selected granules are reported as read, the same as by the normal read.
SET use_skip_indexes_on_data_read = 0;

SELECT 'selected ranges';
SELECT count() FROM tab WHERE hasAnyTokens(text, ['needle', 'pin'])
SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_selected_ranges';
SELECT count() FROM tab WHERE hasAnyTokens(text, ['needle', 'pin'])
SETTINGS query_plan_optimize_count_from_text_index = 0, log_comment = '05401_selected_ranges_off';

-- The first slice of a part reports the rows of the selected ranges of the part.
SYSTEM FLUSH LOGS query_log;
SELECT read_rows FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05401_all_sliced';

-- The randomized MergeTree settings change the granules selected by `needle` and `pin`, so the read rows are compared
-- with the normal read.
SELECT countDistinct(read_rows), count() FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05401_selected_ranges', '05401_selected_ranges_off');

-- The counts without cursors are split into slices too: the non-lazy path reads the posting blocks of the slice and
-- clips the postings folded by the analysis (`rare`) to it.
SELECT 'materialize';
SELECT 'all', count() FROM tab WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_posting_list_apply_mode = 'materialize';
SELECT 'all edge', count() FROM tab WHERE hasAllTokens(text, ['seventh', 'edge']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_posting_list_apply_mode = 'materialize';
SELECT 'all three', count() FROM tab WHERE hasAllTokens(text, ['half', 'third', 'seventh']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_posting_list_apply_mode = 'materialize';
SELECT 'all three, one stream', count() FROM tab WHERE hasAllTokens(text, ['half', 'third', 'seventh']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1, text_index_posting_list_apply_mode = 'materialize';
SELECT 'normal read all three', count() FROM tab WHERE hasAllTokens(text, ['half', 'third', 'seventh']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'any', count() FROM tab WHERE hasAnyTokens(text, ['seventh', 'tail']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, text_index_posting_list_apply_mode = 'materialize';

-- The parts are analyzed while the pipeline is built only until each stream has a slice, and the sources analyze the rest.
-- `half` and `third` have many blocks of postings in the even partitions and one block in each of the odd ones, so the
-- odd parts are counted by the analysis.
CREATE TABLE tab_many_parts
(
    p UInt64,
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', posting_list_block_size = 1000) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id PARTITION BY p
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

SYSTEM STOP MERGES tab_many_parts;

INSERT INTO tab_many_parts SELECT number % 20 AS p, number, concat(
    'every',
    if(p % 2 = 0 ? intDiv(number, 20) % 2 = 0 : intDiv(number, 20) % 20 = 0, ' half', ''),
    if(p % 2 = 0 ? intDiv(number, 20) % 3 = 0 : intDiv(number, 20) % 30 = 0, ' third', ''))
FROM numbers(200000);

SELECT 'many parts';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_many_parts WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'all, one stream', count() FROM tab_many_parts WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_many_parts';
SELECT 'all', count() FROM tab_many_parts WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_many_parts';
SELECT 'any, one stream', count() FROM tab_many_parts WHERE hasAnyTokens(text, ['half', 'third']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_many_parts';
SELECT 'any', count() FROM tab_many_parts WHERE hasAnyTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1, log_comment = '05401_many_parts';
SELECT 'normal read all', count() FROM tab_many_parts WHERE hasAllTokens(text, ['half', 'third']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'normal read any', count() FROM tab_many_parts WHERE hasAnyTokens(text, ['half', 'third']) SETTINGS query_plan_optimize_count_from_text_index = 0;

-- The rows of each part are reported once.
SYSTEM FLUSH LOGS query_log;
SELECT groupUniqArray(read_rows), count() FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05401_many_parts';

CREATE TABLE tab_none
(
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'none', posting_list_block_size = 1000) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO tab_none SELECT number, concat('every', if(number % 2 = 0, ' half', ''), if(number % 3 = 0, ' third', ''), if(number < 100, ' rare', ''))
FROM numbers(600000);

OPTIMIZE TABLE tab_none FINAL;

-- The uncompressed blocks are cheap to combine, so a part of this size is not split.
SELECT 'codec none';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_none WHERE hasAllTokens(text, ['rare', 'half']) SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'all rare', count() FROM tab_none WHERE hasAllTokens(text, ['rare', 'half']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all', count() FROM tab_none WHERE hasAllTokens(text, ['half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all three', count() FROM tab_none WHERE hasAllTokens(text, ['every', 'half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all three rare', count() FROM tab_none WHERE hasAllTokens(text, ['rare', 'half', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'all three, one stream', count() FROM tab_none WHERE hasAllTokens(text, ['every', 'half', 'third']) SETTINGS max_threads = 1, query_plan_optimize_count_from_text_index = 1;
SELECT 'normal read all three', count() FROM tab_none WHERE hasAllTokens(text, ['every', 'half', 'third']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'any rare', count() FROM tab_none WHERE hasAnyTokens(text, ['rare', 'third']) SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'single token', count() FROM tab_none WHERE hasToken(text, 'half') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;

-- A phrase is matched in whole chunks of phrase results of the slices, and a phrase of one token is counted from the
-- dictionary, so its part is not split. `alpha` and `beta` have many blocks of postings, `gamma` and `delta` one.
CREATE TABLE tab_phrase
(
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'pfor', posting_list_block_size = 1000) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO tab_phrase SELECT number, concat(if(number % 3 = 0, 'alpha beta', 'beta alpha'), if(number % 1000 = 0, ' gamma delta', ''))
FROM numbers(600000);

OPTIMIZE TABLE tab_phrase FINAL;

SELECT 'phrase';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_phrase WHERE hasPhrase(text, 'alpha') SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_phrase WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'two tokens', count() FROM tab_phrase WHERE hasPhrase(text, 'alpha beta') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'one token', count() FROM tab_phrase WHERE hasPhrase(text, 'alpha') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'frequent and rare token', count() FROM tab_phrase WHERE hasPhrase(text, 'beta gamma') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'rare tokens', count() FROM tab_phrase WHERE hasPhrase(text, 'gamma delta') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'rare tokens reversed', count() FROM tab_phrase WHERE hasPhrase(text, 'delta gamma') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'normal read', count() FROM tab_phrase WHERE hasPhrase(text, 'alpha beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'normal read rare tokens', count() FROM tab_phrase WHERE hasPhrase(text, 'gamma delta') SETTINGS query_plan_optimize_count_from_text_index = 0;

-- Every token has one block of postings, which all slices share. A phrase that repeats one token is matched by positions,
-- so its part is split too.
CREATE TABLE tab_phrase_one_block
(
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'pfor') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO tab_phrase_one_block SELECT number, multiIf(number % 4 = 0, 'go go go', number % 4 = 1, 'go stop go', number % 4 = 2, 'stop go go', 'go stop')
FROM numbers(200000);

OPTIMIZE TABLE tab_phrase_one_block FINAL;

SELECT 'phrase, one block';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go stop') SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go go') SETTINGS max_threads = 4)
WHERE explain LIKE '%TextIndexCount%';
SELECT 'two tokens', count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go stop') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'repeated token', count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go go') SETTINGS max_threads = 4, query_plan_optimize_count_from_text_index = 1;
SELECT 'normal read two tokens', count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go stop') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT 'normal read repeated token', count() FROM tab_phrase_one_block WHERE hasPhrase(text, 'go go') SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab;
DROP TABLE tab_none;
DROP TABLE tab_many_parts;
DROP TABLE tab_phrase;
DROP TABLE tab_phrase_one_block;
