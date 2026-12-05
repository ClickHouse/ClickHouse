-- Tags: no-parallel-replicas
-- no-parallel-replicas: the block-read assertions use the initiator's ProfileEvents.

-- A dictionary block is read only if the `LIKE` pattern DFA accepts some string between its first token and the next block's.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET optimize_rewrite_like_perfect_affix = 0;
SET text_index_like_min_pattern_length = 1;
SET max_threads = 1;
SET log_queries = 1;
SET log_profile_events = 1;

DROP TABLE IF EXISTS text_planned;

CREATE TABLE text_planned
(
    id UInt32,
    body String,
    INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4)
) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 4;

-- Blocks 0-15 hold `caa000`..`caa063`, block 16 holds the four matches of `c_che`, blocks 17-32 hold `zzz000`..`zzz063`.
INSERT INTO text_planned
SELECT number, concat('caa', leftPad(toString(number), 3, '0')) FROM numbers(64)
UNION ALL SELECT 100 + number, concat('zzz', leftPad(toString(number), 3, '0')) FROM numbers(64)
UNION ALL SELECT * FROM values('id UInt32, body String', (200, 'cache'), (201, 'cbche'), (202, 'ccche'), (203, 'cdche'));
OPTIMIZE TABLE text_planned FINAL;

-- Block 15 ends right before `cache`, the smallest match, so only block 16 is read.
SELECT arraySort(groupArray(id)) FROM text_planned WHERE body LIKE 'c_che' SETTINGS log_comment = '05872_one_block';
SELECT arraySort(groupArray(id)) FROM text_planned WHERE body LIKE 'c_che' SETTINGS use_skip_indexes = 0;
-- Two patterns read the union of their blocks: 16 and the last block.
SELECT arraySort(groupArray(id)) FROM text_planned WHERE body LIKE 'c_che' OR body LIKE 'z_z063' SETTINGS log_comment = '05872_union';
SELECT arraySort(groupArray(id)) FROM text_planned WHERE body LIKE 'c_che' OR body LIKE 'z_z063' SETTINGS use_skip_indexes = 0;
-- A missing token reads the block whose key range holds it, and nothing if it sorts before the first token.
SELECT count() FROM text_planned WHERE body LIKE 'c_chx' SETTINGS log_comment = '05872_missing_inside';
SELECT count() FROM text_planned WHERE body LIKE 'b_b' SETTINGS log_comment = '05872_missing_before';
SELECT count() FROM text_planned WHERE body LIKE 'zzz9_9' SETTINGS log_comment = '05872_missing_after';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TextIndexReadDictionaryBlocks']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment IN ('05872_one_block', '05872_union', '05872_missing_inside', '05872_missing_before', '05872_missing_after')
    AND event_date >= yesterday() AND event_time >= now() - 600
ORDER BY log_comment;

-- Short tokens over three letters spread the matches over many small blocks; every pattern must agree with the scan.
DROP TABLE text_planned;
CREATE TABLE text_planned
(
    id UInt32,
    body String,
    INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 3)
) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64;

INSERT INTO text_planned
SELECT number, arrayStringConcat(arrayMap(i -> char(97 + cityHash64(number, i) % 3), range(1 + number % 6)))
FROM numbers(3000);
OPTIMIZE TABLE text_planned FINAL;

SELECT 'a_c%', count(), (SELECT countIf(body LIKE 'a_c%') FROM text_planned) FROM text_planned WHERE body LIKE 'a_c%';
SELECT 'b%ca', count(), (SELECT countIf(body LIKE 'b%ca') FROM text_planned) FROM text_planned WHERE body LIKE 'b%ca';
SELECT 'c__a%b', count(), (SELECT countIf(body LIKE 'c__a%b') FROM text_planned) FROM text_planned WHERE body LIKE 'c__a%b';
SELECT 'ab%b_c', count(), (SELECT countIf(body LIKE 'ab%b_c') FROM text_planned) FROM text_planned WHERE body LIKE 'ab%b_c';
SELECT 'a_', count(), (SELECT countIf(body LIKE 'a_') FROM text_planned) FROM text_planned WHERE body LIKE 'a_';
SELECT 'cc_c__', count(), (SELECT countIf(body LIKE 'cc_c__') FROM text_planned) FROM text_planned WHERE body LIKE 'cc_c__';
SELECT 'B_A%', count(), (SELECT countIf(body ILIKE 'B_A%') FROM text_planned) FROM text_planned WHERE body ILIKE 'B_A%';
SELECT 'a%c or c_b', count(), (SELECT countIf(body LIKE 'a%c' OR body LIKE 'c_b') FROM text_planned)
FROM text_planned WHERE body LIKE 'a%c' OR body LIKE 'c_b';
SELECT 'a%c and %b%', count(), (SELECT countIf(body LIKE 'a%c' AND body LIKE '%b%') FROM text_planned)
FROM text_planned WHERE body LIKE 'a%c' AND body LIKE '%b%';

DROP TABLE text_planned;
