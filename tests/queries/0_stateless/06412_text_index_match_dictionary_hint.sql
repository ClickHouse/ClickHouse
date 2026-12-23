-- Tags: no-parallel-replicas
-- A `match` pattern without a complete token uses a `splitByNonAlpha` text index as a hint: the dictionary is searched
-- for the tokens that contain a part of every match, folding case as the pattern does. Row 6 holds U+017F (LATIN SMALL
-- LETTER LONG S) and row 7 U+212A (KELVIN SIGN): re2 folds them to `s` and `k` under `(?i)`, so they must stay found.

SET use_query_condition_cache = 0;
SET use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS docs_none;
DROP TABLE IF EXISTS docs_lower_utf8;
DROP TABLE IF EXISTS docs_upper_utf8;
DROP TABLE IF EXISTS docs_case_fold_utf8;
DROP TABLE IF EXISTS docs_lower;
DROP TABLE IF EXISTS docs_upper;
DROP TABLE IF EXISTS docs_nullable;

CREATE TABLE src (id UInt64, s String) ENGINE = Memory;
INSERT INTO src VALUES
    (1, 'duckdb'), (2, 'DuckDB'), (3, 'libmysqlclient'), (4, 'PostgreSQL'),
    (5, 'postgres'), (6, '\xC5\xBFqlite'), (7, 'duc\xE2\x84\xAAdb'), (8, 'nothing'),
    (9, ' sqlite '), (10, 'MongoDB'), (11, 'mysql');

CREATE TABLE docs_none (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_lower_utf8 (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lowerUTF8(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_upper_utf8 (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = upperUTF8(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_case_fold_utf8 (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = caseFoldUTF8(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_lower (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_upper (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = upper(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE docs_nullable (id UInt64, s Nullable(String), INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lowerUTF8(s)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO docs_none SELECT * FROM src;
INSERT INTO docs_lower_utf8 SELECT * FROM src;
INSERT INTO docs_upper_utf8 SELECT * FROM src;
INSERT INTO docs_case_fold_utf8 SELECT * FROM src;
INSERT INTO docs_lower SELECT * FROM src;
INSERT INTO docs_upper SELECT * FROM src;
INSERT INTO docs_nullable SELECT * FROM src;
INSERT INTO docs_nullable VALUES (12, NULL);

SELECT '-- lowerUTF8: rows with the index, rows without it, granules';

SELECT 'issue', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'issue', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_skip_indexes = 0;
SELECT 'issue', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'case-sensitive', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'case-sensitive', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';

-- A plain literal is not served by this path.
SELECT 'literal', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, 'sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'literal', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, 'sqlite') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, 'sqlite')) WHERE explain LIKE '%Granules: %/%';

SELECT 'group', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(sqlite)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'group', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(sqlite)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(sqlite)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'flag', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'flag', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)sqlite') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';

SELECT 'scoped flag', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'scoped flag', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i:duckdb)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'fullMatch', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE fullMatch(s, '(?i)duckdb') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'fullMatch', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE fullMatch(s, '(?i)duckdb') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE fullMatch(s, '(?i)duckdb')) WHERE explain LIKE '%Granules: %/%';

SELECT 'REGEXP', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE s REGEXP '(?i)mysql' SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'REGEXP', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE s REGEXP '(?i)mysql' SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE s REGEXP '(?i)mysql') WHERE explain LIKE '%Granules: %/%';

SELECT 'flag in the middle', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, 'post(?i)GRES') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'flag in the middle', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, 'post(?i)GRES') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, 'post(?i)GRES')) WHERE explain LIKE '%Granules: %/%';

SELECT 'NOT', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE NOT match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'NOT', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE NOT match(s, '(?i)sqlite') SETTINGS use_skip_indexes = 0;
SELECT 'NOT', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE NOT match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE NOT match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';

-- An alternative shorter than `text_index_like_min_pattern_length`, or one without a literal, disables the search.
SELECT 'short alternative', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(ab|duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'short alternative', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(ab|duckdb)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)(ab|duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'no literal', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|.*)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'no literal', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|.*)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|.*)')) WHERE explain LIKE '%Granules: %/%';

-- A complete token keeps using the token search.
SELECT 'token', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, ' sqlite ') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'token', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, ' sqlite ') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, ' sqlite ')) WHERE explain LIKE '%Granules: %/%';

SELECT 'dictionary scan disabled', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 0) WHERE explain LIKE '%Granules: %/%';

-- The search result is a row-level hint, checked by `match` itself.
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1) WHERE explain LIKE '%\_\_text\_index\_idx\_match\_%';
SELECT 'hint and match', countIf(explain LIKE '%\_\_text\_index\_idx\_match\_%') > 0, countIf(explain LIKE '%match(s, %') > 0 FROM (EXPLAIN actions = 1 SELECT id FROM docs_lower_utf8 WHERE match(s, 'post(?i)GRES') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1);

SELECT '-- other preprocessors: rows with the index, granules';

SELECT 'none issue', arraySort(groupArray(id)) FROM docs_none WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_none WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'none case-sensitive', arraySort(groupArray(id)) FROM docs_none WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_none WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'none flag', arraySort(groupArray(id)) FROM docs_none WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_none WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';
SELECT 'none scoped flag', arraySort(groupArray(id)) FROM docs_none WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_none WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'upperUTF8 issue', arraySort(groupArray(id)) FROM docs_upper_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upperUTF8 case-sensitive', arraySort(groupArray(id)) FROM docs_upper_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upperUTF8 flag', arraySort(groupArray(id)) FROM docs_upper_utf8 WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper_utf8 WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upperUTF8 scoped flag', arraySort(groupArray(id)) FROM docs_upper_utf8 WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper_utf8 WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'caseFoldUTF8 issue', arraySort(groupArray(id)) FROM docs_case_fold_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_case_fold_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'caseFoldUTF8 case-sensitive', arraySort(groupArray(id)) FROM docs_case_fold_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_case_fold_utf8 WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'caseFoldUTF8 flag', arraySort(groupArray(id)) FROM docs_case_fold_utf8 WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_case_fold_utf8 WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';
SELECT 'caseFoldUTF8 scoped flag', arraySort(groupArray(id)) FROM docs_case_fold_utf8 WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_case_fold_utf8 WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'lower issue', arraySort(groupArray(id)) FROM docs_lower WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'lower case-sensitive', arraySort(groupArray(id)) FROM docs_lower WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'lower flag', arraySort(groupArray(id)) FROM docs_lower WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';
SELECT 'lower scoped flag', arraySort(groupArray(id)) FROM docs_lower WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_lower WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT 'upper issue', arraySort(groupArray(id)) FROM docs_upper WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upper case-sensitive', arraySort(groupArray(id)) FROM docs_upper WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper WHERE match(s, '(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upper flag', arraySort(groupArray(id)) FROM docs_upper WHERE match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper WHERE match(s, '(?i)sqlite')) WHERE explain LIKE '%Granules: %/%';
SELECT 'upper scoped flag', arraySort(groupArray(id)) FROM docs_upper WHERE match(s, '(?i:duckdb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_upper WHERE match(s, '(?i:duckdb)')) WHERE explain LIKE '%Granules: %/%';

SELECT '-- Nullable(String) with a NULL row';

SELECT 'nullable issue', arraySort(groupArray(id)) FROM docs_nullable WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'nullable issue', arraySort(groupArray(id)) FROM docs_nullable WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_skip_indexes = 0;
SELECT 'granules', groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT id FROM docs_nullable WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)')) WHERE explain LIKE '%Granules: %/%';
SELECT 'nullable NOT', arraySort(groupArray(id)) FROM docs_nullable WHERE NOT match(s, '(?i)sqlite') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'nullable NOT', arraySort(groupArray(id)) FROM docs_nullable WHERE NOT match(s, '(?i)sqlite') SETTINGS use_skip_indexes = 0;

SELECT '-- use_skip_indexes_on_data_read = 1';

SELECT 'on data read issue', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, '(?i)(duckdb|mysql|postgres(?:ql)?|sqlite|mongodb)') SETTINGS use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'on data read flag in the middle', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE match(s, 'post(?i)GRES') SETTINGS use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'on data read NOT', arraySort(groupArray(id)) FROM docs_lower_utf8 WHERE NOT match(s, '(?i)sqlite') SETTINGS use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;

DROP TABLE src;
DROP TABLE docs_none;
DROP TABLE docs_lower_utf8;
DROP TABLE docs_upper_utf8;
DROP TABLE docs_case_fold_utf8;
DROP TABLE docs_lower;
DROP TABLE docs_upper;
DROP TABLE docs_nullable;
