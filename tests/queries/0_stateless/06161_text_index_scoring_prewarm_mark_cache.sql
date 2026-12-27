-- The document lengths (`.dl`) of a text index with `scoring = 'bm25'` have a mark per data granule, while the other
-- substreams of the index have a single mark. Prewarming the index mark cache loaded `.dl` with the mark count of
-- the index and failed with `Too many marks in file`.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1, index_granularity = 1000;

INSERT INTO tab SELECT number, 'a b' FROM numbers(100000);

SYSTEM PREWARM MARK CACHE tab;
SELECT count() FROM tab WHERE hasToken(s, 'a');

-- The document lengths of a merged part are written by `MergeTextIndexesTask`.
INSERT INTO tab SELECT 100000 + number, 'a c' FROM numbers(50000);
OPTIMIZE TABLE tab FINAL;

SYSTEM PREWARM MARK CACHE tab;
SELECT count() FROM tab WHERE hasToken(s, 'a');
SELECT count() FROM tab WHERE hasToken(s, 'c');

DROP TABLE tab;
