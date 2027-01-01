-- Validation of the `coarse_granularity` argument of a text index.

DROP TABLE IF EXISTS tab;

-- The argument is experimental.
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 16))
ENGINE = MergeTree ORDER BY tuple(); -- { serverError SUPPORT_IS_DISABLED }

-- Not a power of two, or out of the range [2, 65536].
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 1))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 24))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 131072))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1; -- { serverError BAD_ARGUMENTS }

-- Posting lists without packed blocks, positions and scoring weights are not supported.
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'none', coarse_granularity = 16))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', coarse_granularity = 16, support_phrase_search = 1))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', coarse_granularity = 16, scoring = 'bm25'))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1, allow_experimental_text_index_scoring = 1; -- { serverError BAD_ARGUMENTS }

-- The codec is not taken from the table setting: its later change to 'none' would make the stored definition invalid.
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), coarse_granularity = 16))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1, text_index_posting_list_codec = 'pfor'; -- { serverError BAD_ARGUMENTS }

-- 0 is the default: posting lists of single rows, no experimental setting needed.
CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), coarse_granularity = 0))
ENGINE = MergeTree ORDER BY tuple();
DROP TABLE tab;

CREATE TABLE tab (s String, INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 65536))
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_coarse_granularity = 1;
SELECT name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';
INSERT INTO tab VALUES ('hello world'), ('another row');
SELECT count() FROM tab WHERE hasAnyTokens(s, 'wor');
DROP TABLE tab;

-- The experimental setting is checked only for a new index: an `ADD INDEX` needs it in the table settings.
CREATE TABLE tab (s String) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 16); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE tab MODIFY SETTING allow_experimental_text_index_coarse_granularity = 1;
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = ngrams(3), coarse_granularity = 16); -- { serverError BAD_ARGUMENTS }
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 16);
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'tab';

-- After the setting is turned off and the default codec becomes 'none', the table can be loaded and altered, and the index is used,
-- but a new coarse index is rejected.
INSERT INTO tab VALUES ('hello world'), ('another row');
ALTER TABLE tab MODIFY SETTING allow_experimental_text_index_coarse_granularity = 0, text_index_posting_list_codec = 'none';
DETACH TABLE tab;
ATTACH TABLE tab;
ALTER TABLE tab ADD COLUMN t String;
SELECT count() FROM tab WHERE hasAnyTokens(s, 'wor') SETTINGS force_data_skipping_indices = 'idx';
ALTER TABLE tab ADD INDEX idx_t t TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 16); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE tab DROP INDEX idx, ADD INDEX idx s TYPE text(tokenizer = ngrams(3), posting_list_codec = 'pfor', coarse_granularity = 32); -- { serverError SUPPORT_IS_DISABLED }
DROP TABLE tab;
