-- Tags: no-parallel-replicas
-- no-parallel-replicas: the block-read assertions use the initiator's ProfileEvents.

SET enable_full_text_index = 1;
SET use_skip_indexes = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET optimize_rewrite_like_perfect_affix = 0;
SET text_index_like_min_pattern_length = 1;

DROP TABLE IF EXISTS text_ngram;
DROP TABLE IF EXISTS text_ngram_2;
DROP TABLE IF EXISTS text_ngram_4;
DROP TABLE IF EXISTS text_ngram_5;
DROP TABLE IF EXISTS text_ngram_materialized;

CREATE TABLE text_ngram (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_ngram_filter = 1)
)
ENGINE = MergeTree
ORDER BY id; -- { serverError BAD_ARGUMENTS }

CREATE TABLE text_ngram (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_ngram_filter = 6)
)
ENGINE = MergeTree
ORDER BY id; -- { serverError BAD_ARGUMENTS }

CREATE TABLE text_ngram (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4, dictionary_ngram_filter = 3)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4;

INSERT INTO text_ngram
SELECT number, concat('f', leftPad(toString(number), 3, '0')) FROM numbers(63)
UNION ALL SELECT * FROM values('id UInt32, body String', (200, 'aneedle'), (201, 'mneedle'), (202, 'zneedle'));
INSERT INTO text_ngram
SELECT 100 + number, concat('p', leftPad(toString(number), 3, '0')) FROM numbers(61)
UNION ALL SELECT * FROM values('id UInt32, body String', (203, 'xabcx'), (204, 'xbcdx'));
OPTIMIZE TABLE text_ngram FINAL;

SELECT 'ngram size = 3';

SELECT '-- LIKE and ILIKE';
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body LIKE '%needle%' SETTINGS log_comment = '05979_like';
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body LIKE '%needle%' SETTINGS use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body ILIKE '%NEEDLE' SETTINGS log_comment = '05979_ilike';
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body ILIKE '%NEEDLE' SETTINGS use_skip_indexes = 0;
SELECT count() FROM text_ngram WHERE body LIKE '%Needle%' SETTINGS log_comment = '05979_like_case';

SELECT '-- Two patterns';
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body LIKE '%needle%' OR body LIKE '%p05_' SETTINGS log_comment = '05979_union';
SELECT arraySort(groupArray(id)) FROM text_ngram WHERE body LIKE '%needle%' OR body LIKE '%p05_' SETTINGS use_skip_indexes = 0;

SELECT '-- All n-grams in one block';
SELECT count() FROM text_ngram WHERE body LIKE '%abcd%' SETTINGS log_comment = '05979_all_ngrams';

SELECT '-- Missing and short literals';
SELECT count() FROM text_ngram WHERE body LIKE '%qqq%' SETTINGS log_comment = '05979_missing';
SELECT count() FROM text_ngram WHERE body LIKE '%ne%' SETTINGS log_comment = '05979_short';
SELECT count() FROM text_ngram WHERE body LIKE '%ne%' SETTINGS use_skip_indexes = 0;

CREATE TABLE text_ngram_2 (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4, dictionary_ngram_filter = 2)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4, text_index_serialization_version = 'v1_with_codec';

CREATE TABLE text_ngram_4 (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4, dictionary_ngram_filter = 4)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4;

CREATE TABLE text_ngram_5 (
  id UInt32,
  body String,
  INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4, dictionary_ngram_filter = 5)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4;

INSERT INTO text_ngram_2 SELECT * FROM text_ngram;
INSERT INTO text_ngram_4 SELECT * FROM text_ngram;
INSERT INTO text_ngram_5 SELECT * FROM text_ngram;

SELECT 'ngram size = 2';
SELECT count() FROM text_ngram_2 WHERE body LIKE '%ne%' SETTINGS log_comment = '05979_size_2_ne';
SELECT arraySort(groupArray(id)) FROM text_ngram_2 WHERE body LIKE '%needle%' SETTINGS log_comment = '05979_size_2_needle';
SELECT 'ngram size = 4';
SELECT count() FROM text_ngram_4 WHERE body LIKE '%abcd%' SETTINGS log_comment = '05979_size_4_abcd';
SELECT count() FROM text_ngram_4 WHERE body LIKE '%abc%' SETTINGS log_comment = '05979_size_4_abc';
SELECT arraySort(groupArray(id)) FROM text_ngram_4 WHERE body ILIKE '%NEEDLE' SETTINGS log_comment = '05979_size_4_needle';
SELECT 'ngram size = 5';
SELECT arraySort(groupArray(id)) FROM text_ngram_5 WHERE body LIKE '%xabcx%' SETTINGS log_comment = '05979_size_5_xabcx';
SELECT count() FROM text_ngram_5 WHERE body LIKE '%abcd%' SETTINGS log_comment = '05979_size_5_abcd';

SELECT 'Dictionary blocks read';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexReadDictionaryBlocks']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment IN ('05979_like', '05979_ilike', '05979_like_case', '05979_union', '05979_all_ngrams', '05979_missing', '05979_short',
        '05979_size_2_ne', '05979_size_2_needle', '05979_size_4_abcd', '05979_size_4_abc', '05979_size_4_needle', '05979_size_5_xabcx', '05979_size_5_abcd')
    AND event_date >= yesterday() AND event_time >= now() - 600
ORDER BY log_comment;

SELECT 'MATERIALIZE INDEX';
CREATE TABLE text_ngram_materialized (
  id UInt32,
  body String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4;
INSERT INTO text_ngram_materialized SELECT * FROM text_ngram;
ALTER TABLE text_ngram_materialized ADD INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4, dictionary_ngram_filter = 3);
ALTER TABLE text_ngram_materialized MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;

SELECT arraySort(groupArray(id)) FROM text_ngram_materialized WHERE body LIKE '%needle%' SETTINGS log_comment = '05979_materialized';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexReadDictionaryBlocks']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05979_materialized'
    AND event_date >= yesterday() AND event_time >= now() - 600;

DROP TABLE text_ngram;
DROP TABLE text_ngram_2;
DROP TABLE text_ngram_4;
DROP TABLE text_ngram_5;
DROP TABLE text_ngram_materialized;
