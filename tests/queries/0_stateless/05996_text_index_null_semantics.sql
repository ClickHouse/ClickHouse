-- A text-search function over a Nullable haystack is NULL exactly where the haystack is NULL, as without the index,
-- whether it is read from the index or evaluated over the preprocessed value or the postprocessed tokens.
-- A NULL that the preprocessor makes only means "no tokens", as in the index, so the function is 0 there.
-- The part with ids 11..15 has no index, so it uses the row-level fallback of direct read.
-- Each line shows: NOT f, f, isNull(f) as filters, and the values of f.

SET use_query_condition_cache = 0;
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab;

SELECT 'Nullable(String)';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'LowCardinality(Nullable(String))';
CREATE TABLE tab (id UInt32, s LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), preprocessor = lower(s)';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), preprocessor = ifNull(s, \'\')';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = ifNull(s, ''));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), preprocessor = ifNull(s, \'hello\') makes a match of NULL';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = ifNull(s, 'hello'));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), preprocessor = nullIf(s, \'\')';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'String, preprocessor = nullIf(s, \'\')';
CREATE TABLE tab (id UInt32, s String) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''));
INSERT INTO tab VALUES (1, 'Hello world'), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), postprocessor = lower(s)';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(s));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Nullable(String), preprocessor = nullIf(s, \'hello\') makes the needle NULL';
CREATE TABLE tab (id UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;
INSERT INTO tab VALUES (11, 'Hello world'), (12, NULL), (13, 'foo'), (14, ''), (15, 'hello there');
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, 'hello'));
INSERT INTO tab VALUES (1, 'Hello world'), (2, NULL), (3, 'foo'), (4, ''), (5, 'hello there');
SELECT 'hasToken(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasToken(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasToken(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasToken(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasToken(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasToken(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, PREWHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 1;
SELECT 'hasAnyTokens(s, \'hello\')', 'direct read, WHERE',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no direct read',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(s, \'hello\')', 'no skip indexes',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, 'hello')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, 'hello') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'Functions over the raw value do not use an index whose preprocessor makes values NULL';
CREATE TABLE tab (id UInt32, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, 'hello world')))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, 'hello world'), (2, 'hello there'), (3, 'foo');
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE s LIKE '%hello%' ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE startsWith(s, 'hello w') ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasTokenOrNull(s, 'world') ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE position(s, 'world') > 0 ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT 'Equality to a needle and text-search functions over the column use it';
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE s = 'hello world' ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE s IN ('hello world', 'foo') ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasToken(s, 'hello') ORDER BY id) SETTINGS use_skip_indexes = 1;
DROP TABLE tab;

SELECT 'A map element is not preprocessed, so it does not use such an index';
CREATE TABLE tab (id UInt32, m Map(String, String),
    INDEX idx mapValues(m) TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(mapValues(m), 'hello world'), postprocessor = lower(mapValues(m))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, map('k', 'hello world')), (2, map('k', 'foo'));
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(m['k'], 'world') ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(m['k'], 'world') ORDER BY id) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE m['k'] = 'hello world' ORDER BY id) SETTINGS use_skip_indexes = 1;
DROP TABLE tab;

SELECT 'mapKeys(m), preprocessor = nullIf(mapKeys(m), \'hello\') makes the key NULL';
CREATE TABLE tab (id UInt32, m Map(String, String), INDEX idx mapKeys(m) TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(mapKeys(m), 'hello')))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, {'hello': 'a'}), (2, {'world': 'b'});
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE m['hello'] = 'a' ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE m['hello'] = 'a' ORDER BY id) SETTINGS use_skip_indexes = 0;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE mapContainsKey(m, 'hello') ORDER BY id) SETTINGS use_skip_indexes = 1;
DROP TABLE tab;

SELECT 'A needle of a column without the index is not preprocessed';
CREATE TABLE tab (id UInt32, s String, other String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = toString(toUInt64(s))))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, '1', 'hello');
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE other = 'hello' ORDER BY id) SETTINGS use_skip_indexes = 1;
DROP TABLE tab;

SELECT 'JSONAllValues(j), preprocessor = nullIf(JSONAllValues(j), \'123\') makes the text of a number NULL';
CREATE TABLE tab (id UInt32, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(JSONAllValues(j), '123')))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, '{"a":123}'), (2, '{"a":456}');
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE j.a = 123 ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE j.a = 123 ORDER BY id) SETTINGS use_skip_indexes = 0;
DROP TABLE tab;

SELECT 'FixedString(8), preprocessor = nullIf(s, concat(\'hello\', \'\0\0\0\')) makes the padded needle NULL';
CREATE TABLE tab (id UInt32, s FixedString(8), INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, concat('hello', '\0\0\0'))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, 'hello'), (2, 'world');
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE s = 'hello' ORDER BY id) SETTINGS use_skip_indexes = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab WHERE s = 'hello' ORDER BY id) SETTINGS use_skip_indexes = 0;
DROP TABLE tab;
