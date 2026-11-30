-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings, no-parallel-replicas
-- no-fasttest: needs an S3 disk.
-- no-parallel-replicas: the request counts use the initiator's ProfileEvents.

-- The dictionary blocks selected by a `LIKE` pattern DFA are read in one bounded request through holes below `remote_read_min_bytes_for_seek`.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET optimize_rewrite_like_perfect_affix = 0;
SET max_threads = 1;
SET remote_filesystem_read_method = 'threadpool';
SET use_page_cache_for_disks_without_file_cache = 0;
SET log_queries = 1;
SET log_profile_events = 1;

DROP TABLE IF EXISTS text_planned_s3;

CREATE TABLE text_planned_s3
(
    id UInt32,
    body String,
    INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 512)
) ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 's3_no_cache';

-- 1016 dictionary blocks. The six matches lie in 8 separate blocks, but in one granule, so the data read has no holes.
INSERT INTO text_planned_s3
SELECT
    if(number % 10000 = 9999 AND intDiv(number, 20000) IN (0, 12, 25), intDiv(number, 20000) * 2 + intDiv(number % 20000, 10000), 100 + number),
    concat(char(97 + intDiv(number, 20000)), leftPad(toString(number % 20000), 5, '0'))
FROM numbers(520000);
OPTIMIZE TABLE text_planned_s3 FINAL;

-- Load the index header into its cache, so both measured queries make the same requests apart from the dictionary.
SELECT count() FROM text_planned_s3 WHERE body LIKE 'b_9999';

SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS log_comment = '05873_read_through';
SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS remote_read_min_bytes_for_seek = 1, log_comment = '05873_seek_every_hole';

SYSTEM FLUSH LOGS query_log;

-- Both queries read the same blocks; reading through the 7 holes between them saves a request per hole.
WITH
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_read_through'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS read_through,
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_seek_every_hole'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS seek_every_hole
SELECT
    read_through.1 AS blocks,
    seek_every_hole.1 AS blocks_seeking,
    seek_every_hole.2 - read_through.2 >= 5 AS holes_read_through;

-- The experimental reader executor gets the byte ranges of the selected blocks as its request map.
SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS use_reader_executor = 1;

DROP TABLE text_planned_s3;
