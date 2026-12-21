-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/137238.
-- `RENAME COLUMN` renames the column in the values of the arguments of a `text` index, but not the names of the arguments.

SET enable_full_text_index = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt64, s String, tokenizer UInt64, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO tab VALUES (1, 'foo bar', 1), (2, 'baz', 2);
ALTER TABLE tab RENAME COLUMN tokenizer TO tk;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT expr, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';
SELECT id, tk FROM tab WHERE hasToken(s, 'foo');
DROP TABLE tab;

CREATE TABLE tab (id UInt64, s String, preprocessor String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s), postprocessor = upper(s))) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO tab VALUES (1, 'Foo Bar', 'a'), (2, 'Baz', 'b');
ALTER TABLE tab RENAME COLUMN preprocessor TO p;
ALTER TABLE tab RENAME COLUMN s TO tokenizer;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT expr, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';
SELECT id, p FROM tab WHERE hasToken(tokenizer, 'Foo');
DROP TABLE tab;

CREATE TABLE tab (id UInt64, s String, preprocessor String ALIAS lower(s), INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = preprocessor)) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO tab VALUES (1, 'Foo Bar'), (2, 'Baz');
ALTER TABLE tab RENAME COLUMN preprocessor TO p;
-- The definition of the index holds either the alias, which the `RENAME` changes to `p` while the name of the argument
-- stays `preprocessor`, or, since https://github.com/ClickHouse/ClickHouse/pull/130661, the expression of the alias,
-- which the `RENAME` does not touch.
SELECT expr, type_full IN ('text(tokenizer = \'splitByNonAlpha\', preprocessor = p)', 'text(tokenizer = \'splitByNonAlpha\', preprocessor = lower(s))') FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';
SELECT id FROM tab WHERE hasToken(s, 'foo');
DROP TABLE tab;

CREATE TABLE tab (id UInt64, s String, splitByNonAlpha UInt64, INDEX idx s TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO tab VALUES (1, 'foo bar', 1), (2, 'baz', 2);
ALTER TABLE tab RENAME COLUMN splitByNonAlpha TO x;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT expr, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';
SELECT id, x FROM tab WHERE hasToken(s, 'foo');
DROP TABLE tab;
