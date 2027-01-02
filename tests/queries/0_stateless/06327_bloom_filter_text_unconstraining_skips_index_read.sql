-- A text bloom filter index whose condition cannot reject any granule is still used, but it is not read:
-- reading it would keep every granule. A condition with a rejecting element still reads it.

DROP TABLE IF EXISTS tok_read;
DROP TABLE IF EXISTS plain_read;

CREATE TABLE tok_read
(
    s String,
    x UInt32,
    INDEX idx s TYPE tokenbf_v1(8192, 3, 0) GRANULARITY 1,
    INDEX idx_x x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 4, auto_statistics_types = '',
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;

CREATE TABLE plain_read (s String, x UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 4;

-- 32 rows, 8 granules. 'google' occurs in three rows, 'realtoken' in one.
INSERT INTO plain_read SELECT s, rowNumberInAllBlocks() FROM values('s String',
    'aa bb cc', 'dd ee ff', 'google alpha', 'gamma google',
    'realtoken here', 'abcdef ghi', 'google omega', 'q7 w7 r7',
    'q8 w8 r8', 'q9 w9 r9', 'q10 w10 r10', 'q11 w11 r11',
    'q12 w12 r12', 'q13 w13 r13', 'q14 w14 r14', 'q15 w15 r15',
    'q16 w16 r16', 'q17 w17 r17', 'q18 w18 r18', 'q19 w19 r19',
    'q20 w20 r20', 'q21 w21 r21', 'q22 w22 r22', 'q23 w23 r23',
    'q24 w24 r24', 'q25 w25 r25', 'q26 w26 r26', 'q27 w27 r27',
    'q28 w28 r28', 'q29 w29 r29', 'q30 w30 r30', 'q31 w31 r31');

INSERT INTO tok_read SELECT s, x FROM plain_read;

-- CI's profile sets `max_rows_to_read`, and with `read_overflow_mode = 'throw'` that turns off applying skip indexes at read time.
SET use_skip_indexes = 1, use_uncompressed_cache = 0, use_query_condition_cache = 0, max_rows_to_read = 0;

-- `EXPLAIN indexes = 1` runs the index analysis at planning and reads no data, so the compressed bytes it
-- reads are those of the skip indexes. A server with an index uncompressed cache serves a granule read before
-- from that cache instead, so its hits count as reads too.
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']))
SETTINGS log_comment = 'index_read_oracle_1_multi_search_any' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE s LIKE '%goog%')
SETTINGS log_comment = 'index_read_oracle_2_like' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE hasToken(s, 'realtoken'))
SETTINGS log_comment = 'index_read_oracle_3_has_token' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE length(s) > 100)
SETTINGS log_comment = 'index_read_oracle_4_no_bloom_atom' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken'))
SETTINGS ignore_data_skipping_indices = 'idx_x', log_comment = 'index_read_oracle_5_mixed_or' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) AND 1)
SETTINGS force_data_skipping_indices = 'idx', log_comment = 'index_read_oracle_6_and_true' FORMAT Null;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) OR 0)
SETTINGS force_data_skipping_indices = 'idx', log_comment = 'index_read_oracle_7_or_false' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT 'index read';
SELECT log_comment, max(ProfileEvents['ReadCompressedBytes'] > 0 OR ProfileEvents['UncompressedCacheHits'] > 0) AS index_read
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'index\\_read\\_oracle\\_%'
GROUP BY log_comment
ORDER BY log_comment;

SELECT 'the index is still used';
SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM tok_read WHERE s LIKE '%goog%' SETTINGS force_data_skipping_indices = 'idx';

SELECT 'a rejecting index next to it still prunes';
SELECT min(sel) < max(tot) AS prunes FROM
(
    SELECT toUInt64(extract(explain, 'Granules: (\\d+)/')) AS sel,
           toUInt64(extract(explain, 'Granules: \\d+/(\\d+)')) AS tot
    FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) AND x = 5)
    WHERE explain ILIKE '%Granules: %/%'
);

SELECT 'results';
-- The index is applied at read time (the default).
SET use_skip_indexes_for_disjunctions = 0, use_skip_indexes_on_data_read = 1;
SELECT (SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) OR x = 5)
     = (SELECT count() FROM plain_read WHERE multiSearchAny(s, ['google']) OR x = 5) AS same_rows;
SELECT (SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) AND x = 5)
     = (SELECT count() FROM plain_read WHERE multiSearchAny(s, ['google']) AND x = 5) AS same_rows;
SELECT (SELECT count() FROM tok_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken'))
     = (SELECT count() FROM plain_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken')) AS same_rows,
       (SELECT count() FROM plain_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken')) > 0 AS rows_returned;

-- The index is applied at planning, with the disjunction merge.
SET use_skip_indexes_for_disjunctions = 1, use_skip_indexes_on_data_read = 0;
SELECT (SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) OR x = 5)
     = (SELECT count() FROM plain_read WHERE multiSearchAny(s, ['google']) OR x = 5) AS same_rows;
SELECT (SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google']) AND x = 5)
     = (SELECT count() FROM plain_read WHERE multiSearchAny(s, ['google']) AND x = 5) AS same_rows;
SELECT (SELECT count() FROM tok_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken'))
     = (SELECT count() FROM plain_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken')) AS same_rows,
       (SELECT count() FROM plain_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken')) > 0 AS rows_returned;

SELECT 'the disjunction merge still prunes a mixed condition';
SELECT min(sel) < max(tot) AS prunes FROM
(
    SELECT toUInt64(extract(explain, 'Granules: (\\d+)/')) AS sel,
           toUInt64(extract(explain, 'Granules: \\d+/(\\d+)')) AS tot
    FROM (EXPLAIN indexes = 1 SELECT count() FROM tok_read WHERE (multiSearchAny(s, ['google']) AND x = 5) OR hasToken(s, 'realtoken'))
    WHERE explain ILIKE '%Granules: %/%'
);

SELECT 'index read at read time';
SET use_skip_indexes_on_data_read = 1, use_skip_indexes_for_disjunctions = 0;
-- One stream, local reads and no columns cache, so that both logged runs read the same column data. The first two runs
-- load the marks.
SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google'])
SETTINGS max_threads = 1, enable_parallel_replicas = 0, use_columns_cache = 0 FORMAT Null;
SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google'])
SETTINGS max_threads = 1, enable_parallel_replicas = 0, use_columns_cache = 0, use_skip_indexes = 0 FORMAT Null;
SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google'])
SETTINGS max_threads = 1, enable_parallel_replicas = 0, use_columns_cache = 0, force_data_skipping_indices = 'idx',
    log_comment = 'read_time_oracle_with_index' FORMAT Null;
SELECT count() FROM tok_read WHERE multiSearchAny(s, ['google'])
SETTINGS max_threads = 1, enable_parallel_replicas = 0, use_columns_cache = 0, use_skip_indexes = 0,
    log_comment = 'read_time_oracle_without_index' FORMAT Null;
-- The read pool's refiner drops marks only on the read-time path, and the refiner setting does not choose that path.
SELECT count() FROM tok_read WHERE hasToken(s, 'realtoken')
SETTINGS max_threads = 1, enable_parallel_replicas = 0, use_columns_cache = 0, force_data_skipping_indices = 'idx',
    use_indexes_refiner_in_read_pools = 1, log_comment = 'read_time_oracle_control_has_token' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = 'read_time_oracle_with_index')
        = sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = 'read_time_oracle_without_index')
    AND sumIf(ProfileEvents['UncompressedCacheHits'], log_comment = 'read_time_oracle_with_index')
        = sumIf(ProfileEvents['UncompressedCacheHits'], log_comment = 'read_time_oracle_without_index') AS same_reads,
    sumIf(ProfileEvents['ReadCompressedBytes'], log_comment = 'read_time_oracle_without_index') > 0 AS data_read,
    sumIf(ProfileEvents['ReadPoolRangeRefinerDroppedMarks'], log_comment = 'read_time_oracle_control_has_token') > 0 AS applied_at_read_time
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'read\\_time\\_oracle\\_%';

DROP TABLE tok_read;
DROP TABLE plain_read;
