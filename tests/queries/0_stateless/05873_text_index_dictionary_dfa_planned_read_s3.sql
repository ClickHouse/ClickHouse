-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings, no-parallel-replicas
-- no-fasttest: needs an S3 disk.
-- no-parallel-replicas: the request counts use the initiator's ProfileEvents.

-- A request for the dictionary blocks selected by a `LIKE` pattern DFA goes through a gap below `remote_read_min_bytes_for_seek` only while its gaps stay no larger than its blocks.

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

INSERT INTO text_planned_s3
SELECT
    if(number % 10000 = 9999 AND intDiv(number, 20000) IN (0, 12, 25), intDiv(number, 20000) * 2 + intDiv(number % 20000, 10000), 100 + number),
    concat(char(97 + intDiv(number, 20000)), leftPad(toString(number % 20000), 5, '0'))
FROM numbers(520000);
OPTIMIZE TABLE text_planned_s3 FINAL;

SELECT 'warm-up';
SELECT count() FROM text_planned_s3 WHERE body LIKE 'b_9999';

SELECT 'sparse blocks';
SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS log_comment = '05873_sparse';
SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS remote_read_min_bytes_for_seek = 1, log_comment = '05873_sparse_seek_every_gap';

SELECT 'dense blocks';
SELECT count() FROM text_planned_s3 WHERE body LIKE 'a0_999' SETTINGS log_comment = '05873_dense';
SELECT count() FROM text_planned_s3 WHERE body LIKE 'a0_999' SETTINGS remote_read_min_bytes_for_seek = 1, log_comment = '05873_dense_seek_every_gap';

SELECT 'reader executor';
SELECT arraySort(groupArray(body)) FROM text_planned_s3 WHERE body LIKE 'a_9999' OR body LIKE 'm_9999' OR body LIKE 'z_9999'
SETTINGS use_reader_executor = 1, remote_filesystem_read_method = 'read', log_comment = '05873_executor';

SYSTEM FLUSH LOGS query_log;

SELECT 'blocks and bytes';
WITH
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject'], ProfileEvents['ReadBufferFromS3Bytes']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_sparse'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS sparse,
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject'], ProfileEvents['ReadBufferFromS3Bytes']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_sparse_seek_every_gap'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS sparse_seek_every_gap,
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject'], ProfileEvents['ReadBufferFromS3Bytes']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_dense'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS dense,
    (SELECT (ProfileEvents['TextIndexReadDictionaryBlocks'], ProfileEvents['S3GetObject'], ProfileEvents['ReadBufferFromS3Bytes']) FROM system.query_log
     WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_dense_seek_every_gap'
         AND event_date >= yesterday() AND event_time >= now() - 600) AS dense_seek_every_gap
SELECT
    sparse.1 AS sparse_blocks,
    sparse_seek_every_gap.1 AS sparse_blocks_seeking,
    sparse.3 <= 2 * sparse_seek_every_gap.3 AS sparse_bytes_bounded,
    dense.1 AS dense_blocks,
    dense_seek_every_gap.1 AS dense_blocks_seeking,
    dense.3 <= 2 * dense_seek_every_gap.3 AS dense_bytes_bounded,
    dense_seek_every_gap.2 - dense.2 >= 5 AS dense_gaps_read_through;

SELECT 'executor requests';
SELECT ProfileEvents['ReaderExecutorSourceRequests'] > 0 AS executor_used FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '05873_executor'
    AND event_date >= yesterday() AND event_time >= now() - 600;

DROP TABLE text_planned_s3;
