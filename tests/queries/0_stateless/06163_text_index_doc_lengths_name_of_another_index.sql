-- With `escape_index_filenames = 0` the file of an index named `idx.dl` (`idx.pos`) has the name of the document lengths
-- (positions) substream of a text index `idx`. A text index without scoring (positions) does not own that file, but it
-- was taken for its own: prewarming the index mark cache loaded it with the wrong mark count and failed with
-- `CANNOT_READ_ALL_DATA`.

DROP TABLE IF EXISTS tab_dl;
DROP TABLE IF EXISTS tab_pos;

CREATE TABLE tab_dl
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX `idx.dl` id TYPE set(0) GRANULARITY 4
)
ENGINE = MergeTree ORDER BY id
SETTINGS escape_index_filenames = 0, index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE tab_pos
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX `idx.pos` id TYPE set(0) GRANULARITY 4
)
ENGINE = MergeTree ORDER BY id
SETTINGS escape_index_filenames = 0, index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO tab_dl SELECT number, 'alpha beta' FROM numbers(20);
INSERT INTO tab_pos SELECT number, 'alpha beta' FROM numbers(20);

SYSTEM PREWARM MARK CACHE tab_dl;
SYSTEM PREWARM MARK CACHE tab_pos;

SELECT count() FROM tab_dl WHERE hasToken(s, 'alpha') SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM tab_dl WHERE id = 5 SETTINGS force_data_skipping_indices = '`idx.dl`';
SELECT count() FROM tab_pos WHERE hasPhrase(s, 'alpha beta') SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM tab_pos WHERE id = 5 SETTINGS force_data_skipping_indices = '`idx.pos`';

-- The merge of the text index does not take the file either.
INSERT INTO tab_dl SELECT 20 + number, 'alpha gamma' FROM numbers(20);
INSERT INTO tab_pos SELECT 20 + number, 'alpha gamma' FROM numbers(20);
OPTIMIZE TABLE tab_dl FINAL;
OPTIMIZE TABLE tab_pos FINAL;

SYSTEM PREWARM MARK CACHE tab_dl;
SYSTEM PREWARM MARK CACHE tab_pos;

SELECT count() FROM tab_dl WHERE hasToken(s, 'gamma') SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM tab_dl WHERE id = 25 SETTINGS force_data_skipping_indices = '`idx.dl`';
SELECT count() FROM tab_pos WHERE hasPhrase(s, 'alpha gamma') SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM tab_pos WHERE id = 25 SETTINGS force_data_skipping_indices = '`idx.pos`';

CHECK TABLE tab_dl SETTINGS check_query_single_value_result = 1;
CHECK TABLE tab_pos SETTINGS check_query_single_value_result = 1;

DROP TABLE tab_dl;
DROP TABLE tab_pos;
