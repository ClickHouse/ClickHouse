-- https://github.com/ClickHouse/ClickHouse/issues/148335
-- A mutation changes the rows that a SELECT with the same condition returns, also when the query optimizer
-- rewrites the argument of a text search function, so that it no longer has the name of the text index expression.

-- A background mutation takes the settings of the server profile, so the rewrites of the SELECT must not be randomized.
SET optimize_multiif_to_if = 1, optimize_rewrite_regexp_functions = 1, optimize_functions_to_subcolumns = 1,
    optimize_empty_string_comparisons = 1, optimize_time_filter_with_preimage = 1, optimize_rewrite_like_perfect_affix = 1,
    optimize_if_transform_strings_to_enum = 0, optimize_if_chain_to_multiif = 0, optimize_if_transform_const_strings_to_lowcardinality = 1;
SET mutations_sync = 2, lightweight_deletes_sync = 2, alter_update_mode = 'heavy', lightweight_delete_mode = 'alter_update';

DROP TABLE IF EXISTS tab_case;
DROP TABLE IF EXISTS tab_if;
DROP TABLE IF EXISTS tab_update;
DROP TABLE IF EXISTS tab_update_if;
DROP TABLE IF EXISTS tab_regexp;
DROP TABLE IF EXISTS tab_ids;
DROP TABLE IF EXISTS tab_fly;
DROP TABLE IF EXISTS tab_fly_if;
DROP TABLE IF EXISTS tab_date;
DROP TABLE IF EXISTS tab_map;
DROP TABLE IF EXISTS tab_bad;

SELECT 'Index on CASE, ALTER DELETE';
CREATE TABLE tab_case (id UInt32, s String, INDEX idx (CASE WHEN s != '' THEN s ELSE 'none' END) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(CASE WHEN s != '' THEN s ELSE 'none' END))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_case VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SELECT 'select', arraySort(groupArray(id)) FROM tab_case WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_case DELETE WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
SELECT 'left', arraySort(groupArray(id)) FROM tab_case;

SELECT 'Index on if, ALTER DELETE';
CREATE TABLE tab_if (id UInt32, s String, INDEX idx if(s != '', s, 'none') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(if(s != '', s, 'none')))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_if VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SELECT 'select', arraySort(groupArray(id)) FROM tab_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_if DELETE WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
SELECT 'left', arraySort(groupArray(id)) FROM tab_if;

SELECT 'Other kinds of mutations';
CREATE TABLE tab_update (id UInt32, s String, a UInt8 DEFAULT 0, b UInt8 DEFAULT 0, c UInt8 DEFAULT 0, d UInt8 DEFAULT 0, INDEX idx (CASE WHEN s != '' THEN s ELSE 'none' END) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(CASE WHEN s != '' THEN s ELSE 'none' END))) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO tab_update (id, s) VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SELECT 'select', arraySort(groupArray(id)) FROM tab_update WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_update UPDATE a = 1 WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_update UPDATE b = hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') WHERE 1;
UPDATE tab_update SET c = 1 WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
UPDATE tab_update SET d = hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') WHERE 1;
SELECT 'updated', arraySort(groupArray((id, a, b, c, d))) FROM tab_update;
DELETE FROM tab_update WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
SELECT 'left by DELETE', arraySort(groupArray(id)) FROM tab_update;
INSERT INTO tab_update (id, s) VALUES (4, 'Hello World'), (5, 'HELLO all');
DELETE FROM tab_update WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT 'left by DELETE as a lightweight update', arraySort(groupArray(id)) FROM tab_update;

SELECT 'Other kinds of mutations, index on if';
CREATE TABLE tab_update_if (id UInt32, s String, a UInt8 DEFAULT 0, b UInt8 DEFAULT 0, c UInt8 DEFAULT 0, d UInt8 DEFAULT 0, INDEX idx if(s != '', s, 'none') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(if(s != '', s, 'none')))) ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO tab_update_if (id, s) VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SELECT 'select', arraySort(groupArray(id)) FROM tab_update_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_update_if UPDATE a = 1 WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
ALTER TABLE tab_update_if UPDATE b = hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') WHERE 1;
UPDATE tab_update_if SET c = 1 WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
UPDATE tab_update_if SET d = hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') WHERE 1;
SELECT 'updated', arraySort(groupArray((id, a, b, c, d))) FROM tab_update_if;
DELETE FROM tab_update_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO');
SELECT 'left by DELETE', arraySort(groupArray(id)) FROM tab_update_if;
INSERT INTO tab_update_if (id, s) VALUES (4, 'Hello World'), (5, 'HELLO all');
DELETE FROM tab_update_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT 'left by DELETE as a lightweight update', arraySort(groupArray(id)) FROM tab_update_if;

SELECT 'Index on replaceRegexpAll';
CREATE TABLE tab_regexp (id UInt32, s String, INDEX idx replaceRegexpAll(s, '^x', '') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(replaceRegexpAll(s, '^x', '')))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_regexp VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SELECT 'select', arraySort(groupArray(id)) FROM tab_regexp WHERE hasToken(replaceRegexpAll(s, '^x', ''), 'HELLO');
ALTER TABLE tab_regexp DELETE WHERE hasToken(replaceRegexpAll(s, '^x', ''), 'HELLO');
SELECT 'left', arraySort(groupArray(id)) FROM tab_regexp;

SELECT 'Condition in a nested query';
CREATE TABLE tab_ids (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_ids VALUES (1), (2), (3), (4), (5);
INSERT INTO tab_case VALUES (4, 'Hello World'), (5, 'HELLO all');
SELECT 'select', arraySort(groupArray(id)) FROM tab_ids WHERE id IN (SELECT id FROM tab_case WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO'));
ALTER TABLE tab_ids DELETE WHERE id IN (SELECT id FROM tab_case WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO'));
SELECT 'left', arraySort(groupArray(id)) FROM tab_ids;
INSERT INTO tab_if VALUES (1, 'Hello World'), (2, 'HELLO all');
SELECT 'select, index on if', arraySort(groupArray(id)) FROM tab_ids WHERE id IN (SELECT id FROM tab_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO'));
ALTER TABLE tab_ids DELETE WHERE id IN (SELECT id FROM tab_if WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO'));
SELECT 'left', arraySort(groupArray(id)) FROM tab_ids;

SELECT 'Mutation applied on the fly';
CREATE TABLE tab_fly (id UInt32, s String, INDEX idx (CASE WHEN s != '' THEN s ELSE 'none' END) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(CASE WHEN s != '' THEN s ELSE 'none' END))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_fly VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SYSTEM STOP MERGES tab_fly;
ALTER TABLE tab_fly DELETE WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') SETTINGS mutations_sync = 0;
SELECT 'left', arraySort(groupArray(id)) FROM tab_fly SETTINGS apply_mutations_on_fly = 1;
CREATE TABLE tab_fly_if (id UInt32, s String, INDEX idx if(s != '', s, 'none') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(if(s != '', s, 'none')))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_fly_if VALUES (1, 'Hello World'), (2, 'HELLO all'), (3, 'foo');
SYSTEM STOP MERGES tab_fly_if;
ALTER TABLE tab_fly_if DELETE WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') SETTINGS mutations_sync = 0;
SELECT 'left, index on if', arraySort(groupArray(id)) FROM tab_fly_if SETTINGS apply_mutations_on_fly = 1;
-- The settings of the reader do not change what the mutation deletes.
SELECT 'left, index on if, other settings of the reader', arraySort(groupArray(id)) FROM tab_fly_if SETTINGS apply_mutations_on_fly = 1, optimize_multiif_to_if = 0;

-- Under a comparison `toYear(d) = 2024` is not rewritten to a range of `d`, so the argument keeps the name of the index expression.
SELECT 'Comparison around the function';
CREATE TABLE tab_date (id UInt32, s String, d Date, INDEX idx if(toYear(d) = 2024, s, 'none') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(if(toYear(d) = 2024, s, 'none')))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_date VALUES (1, 'Hello World', '2024-05-05'), (2, 'HELLO all', '2024-05-05'), (3, 'foo', '2024-05-05');
SELECT 'select', arraySort(groupArray(id)) FROM tab_date WHERE hasToken(if(toYear(d) = 2024, s, 'none'), 'HELLO') = 0;
ALTER TABLE tab_date DELETE WHERE hasToken(if(toYear(d) = 2024, s, 'none'), 'HELLO') = 0;
SELECT 'left', arraySort(groupArray(id)) FROM tab_date;

-- The second command must read the map that the first command writes, not the subcolumn `m.keys` of the old map.
SELECT 'Condition over a column updated by an earlier command';
CREATE TABLE tab_map (id UInt32, s String, m Map(String, String), v UInt8, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s))) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO tab_map VALUES (1, 'foo', map('k', 'a'), 0), (2, 'bar', map('k', 'a'), 0);
ALTER TABLE tab_map UPDATE m = map('new', 'a') WHERE id = 1, UPDATE v = 1 WHERE hasToken(if(has(mapKeys(m), 'new'), s, 'none'), 'foo');
SELECT 'updated', arraySort(groupArray(id)) FROM tab_map WHERE v = 1;

-- The mutation runs with the settings of the server profile, so `ALTER` checks the condition with them too.
-- The nested query calls the function outside of a filter, because a filter can read the index instead.
SELECT 'Condition that only the server profile rejects';
CREATE TABLE tab_bad (id UInt32, s String, INDEX idx if(s != '', s, 'none') TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = concat(if(s != '', s, 'none'), '-x'))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_bad VALUES (1, 'Hello World'), (2, 'HELLO all');
INSERT INTO tab_ids VALUES (1), (2);
ALTER TABLE tab_bad DELETE WHERE hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') SETTINGS optimize_multiif_to_if = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE tab_ids DELETE WHERE id IN (SELECT id * hasToken(CASE WHEN s != '' THEN s ELSE 'none' END, 'HELLO') FROM tab_bad) SETTINGS optimize_multiif_to_if = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }
SELECT 'unfinished', count() FROM system.mutations WHERE database = currentDatabase() AND table IN ('tab_bad', 'tab_ids') AND NOT is_done;

DROP TABLE tab_case;
DROP TABLE tab_if;
DROP TABLE tab_update;
DROP TABLE tab_update_if;
DROP TABLE tab_regexp;
DROP TABLE tab_ids;
DROP TABLE tab_fly;
DROP TABLE tab_fly_if;
DROP TABLE tab_date;
DROP TABLE tab_map;
DROP TABLE tab_bad;
