-- A text index with `support_phrase_search = 1` needs a posting list codec, because phrase search walks its block index.
-- The codec `none` is rejected, whether it comes from the index argument or from the table setting.

DROP TABLE IF EXISTS tab;

SELECT '-- the index argument none is rejected';
CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'none')
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- the table setting none is rejected';
CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'none'; -- { serverError BAD_ARGUMENTS }

SELECT '-- the index argument wins over the table setting none';
CREATE TABLE tab
(
    id UInt32,
    s String,
    t String,
    u String,
    w String,
    INDEX idx_phrase s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1, posting_list_codec = 'bitpacking'),
    INDEX idx_token t TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'none';
INSERT INTO tab SELECT number, if(number % 2 = 0, 'alpha beta', 'beta alpha') AS v, v, v, v FROM numbers(1000);
SELECT has_compressed_postings FROM mergeTreeTextIndex(currentDatabase(), tab, idx_phrase) WHERE token = 'alpha';
SELECT has_compressed_postings FROM mergeTreeTextIndex(currentDatabase(), tab, idx_token) WHERE token = 'alpha';
SELECT count() FROM tab WHERE hasPhrase(s, 'alpha beta');

SELECT '-- adding a phrase search index that inherits the table setting none is rejected';
ALTER TABLE tab ADD INDEX idx_phrase_2 u TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1); -- { serverError BAD_ARGUMENTS }
-- Without phrase search the codec `none` is allowed.
ALTER TABLE tab ADD INDEX idx_none w TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'none');
DROP TABLE tab;

SELECT '-- changing the table setting to none under a phrase search index is rejected';
CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, text_index_posting_list_codec = 'pfor';
ALTER TABLE tab MODIFY SETTING text_index_posting_list_codec = 'none'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE tab MODIFY SETTING text_index_posting_list_codec = 'bitpacking';
DROP TABLE tab;
