-- `hasToken`, `hasTokenCaseInsensitive` and the two-argument `hasAllTokens` split by `splitByNonAlpha` whatever
-- the tokenizer of a `bloom_sliced` index is, so the index must not prune rows these functions accept.
-- A stateful tokenizer (`sparseGrams`) must produce complete tombstones under a lossy preprocessor.
-- `RENAME COLUMN` of a table with a `bloom_sliced` index neither counts as adding an index nor as changing
-- the transform of its preprocessor.

SET allow_experimental_bloom_sliced_index = 1;

DROP TABLE IF EXISTS token_order;
CREATE TABLE token_order (s String, INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO token_order VALUES ('bar foo');
SELECT 'ngrams hasAllTokens', count() FROM token_order WHERE hasAllTokens(s, 'foo bar');
SELECT 'ngrams hasToken', count() FROM token_order WHERE hasToken(s, 'foo');
SELECT 'ngrams hasToken absent', count() FROM token_order WHERE hasToken(s, 'baz');
DROP TABLE token_order;

DROP TABLE IF EXISTS token_boundaries;
CREATE TABLE token_boundaries (s String, INDEX idx s TYPE bloom_sliced(tokenizer = splitByString(['|']), preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO token_boundaries VALUES ('hello World');
SELECT 'splitByString hasToken', count() FROM token_boundaries WHERE hasToken(s, 'World');
SELECT 'splitByString hasTokenCaseInsensitive', count() FROM token_boundaries WHERE hasTokenCaseInsensitive(s, 'world');
SELECT 'splitByString hasAllTokens', count() FROM token_boundaries WHERE hasAllTokens(s, 'World hello');
DROP TABLE token_boundaries;

DROP TABLE IF EXISTS sparse_tombstones;
CREATE TABLE sparse_tombstones (s String, INDEX idx s TYPE bloom_sliced(tokenizer = sparseGrams(3, 10), preprocessor = substring(s, 1, 3)))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO sparse_tombstones VALUES ('abcdefghij');
SELECT 'sparseGrams tombstones', count() FROM sparse_tombstones WHERE s LIKE '%defghij%';
DROP TABLE sparse_tombstones;

DROP TABLE IF EXISTS rename_gate;
CREATE TABLE rename_gate (id UInt64, s String, INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY id;
INSERT INTO rename_gate VALUES (1, 'hello world');
SET allow_experimental_bloom_sliced_index = 0;
ALTER TABLE rename_gate RENAME COLUMN s TO renamed;
ALTER TABLE rename_gate ADD INDEX idx2 renamed TYPE bloom_sliced(tokenizer = ngrams(3)); -- { serverError SUPPORT_IS_DISABLED }
SELECT 'rename with the setting disabled', count() FROM rename_gate WHERE renamed LIKE '%hello%';
SET allow_experimental_bloom_sliced_index = 1;
DROP TABLE rename_gate;

DROP TABLE IF EXISTS rename_alias;
CREATE TABLE rename_alias (id UInt64, s String, a String ALIAS lower(s), INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = a))
ENGINE = MergeTree ORDER BY id;
INSERT INTO rename_alias VALUES (1, 'Hello World');
ALTER TABLE rename_alias RENAME COLUMN s TO renamed;
SELECT 'rename of the column of an alias', count() FROM rename_alias WHERE renamed LIKE '%Hello%';
-- The index keeps the transform it was built with, so changing the `ALIAS` does not reinterpret the existing index files.
ALTER TABLE rename_alias MODIFY COLUMN a String ALIAS upper(renamed);
SELECT 'alias changed after the index was declared', count() FROM rename_alias WHERE renamed LIKE '%Hello%';
DROP TABLE rename_alias;
