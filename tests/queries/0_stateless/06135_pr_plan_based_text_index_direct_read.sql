-- Plan-based parallel replicas distribute a read that uses direct read from a text index: the initiator ships the read with the
-- text-search functions rewritten for the index, but without the direct read, which each replica applies when it optimizes the plan.
-- https://github.com/ClickHouse/ClickHouse/issues/116360

DROP TABLE IF EXISTS t_text;
DROP TABLE IF EXISTS t_text_lower;

CREATE TABLE t_text (k UInt64, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE t_text_lower (k UInt64, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;

INSERT INTO t_text SELECT number, if(number % 3 = 0, 'disk error on node', 'all good') FROM numbers(100000);
INSERT INTO t_text_lower SELECT number, if(number % 3 = 0, 'Disk ERROR on node', 'all good') FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 0;
SET query_plan_direct_read_from_text_index = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0;

SELECT 'distributed';
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_text WHERE hasToken(s, 'error')) WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_text_lower WHERE hasToken(s, 'ERROR')) WHERE explain LIKE '%ReadFromParallelReplicas%';

SELECT 'results';
SELECT count(), sum(k) FROM t_text WHERE hasToken(s, 'error') SETTINGS log_comment = '06135_replicas';
SELECT count(), sum(k) FROM t_text WHERE hasAllTokens(s, 'disk error');
SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(s, 'ERROR') SETTINGS log_comment = '06135_replicas';
SELECT count(), sum(k) FROM t_text_lower WHERE hasAllTokens(s, 'DISK error');
-- `PREWHERE` and `WHERE` with different text-search queries, https://github.com/ClickHouse/ClickHouse/issues/113664.
SELECT count(), sum(k) FROM t_text_lower PREWHERE hasToken(s, 'disk') WHERE hasToken(s, 'error');
-- The function on `lower(s)` with a needle that `lower` changes is always false, unlike a lookup in the index.
SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(lower(s), 'ERROR');
SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(lower(s), 'error');

-- A replica does not find the functions rewritten for an index with another preprocessor, so the read stays local and keeps
-- the direct read, as `force_data_skipping_indices` requires.
DROP TABLE IF EXISTS t_text_reverse;
CREATE TABLE t_text_reverse (k UInt64, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = reverse(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_reverse SELECT number, if(number % 3 = 0, 'Disk ERROR on node', 'all good') FROM numbers(100000);
SELECT count(), sum(k) FROM t_text_reverse WHERE hasToken(s, 'ERROR') SETTINGS force_data_skipping_indices = 'idx';
-- Another index of the table does not matter, only the one the read uses.
ALTER TABLE t_text_reverse ADD COLUMN s2 String DEFAULT s, ADD INDEX idx2 s2 TYPE text(tokenizer = 'splitByNonAlpha');
ALTER TABLE t_text_reverse MATERIALIZE COLUMN s2 SETTINGS mutations_sync = 2;
ALTER TABLE t_text_reverse MATERIALIZE INDEX idx2 SETTINGS mutations_sync = 2;
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_text_reverse WHERE hasToken(s2, 'ERROR')) WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT count(), sum(k) FROM t_text_reverse WHERE hasToken(s2, 'ERROR') SETTINGS force_data_skipping_indices = 'idx2';
DROP TABLE t_text_reverse;

-- Nor for an array column, whose preprocessor is applied through `arrayMap`.
DROP TABLE IF EXISTS t_text_array;
CREATE TABLE t_text_array (k UInt64, s Array(String), INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_array SELECT number, [if(number % 3 = 0, 'Disk ERROR on node', 'all good')] FROM numbers(100000);
SELECT count(), sum(k) FROM t_text_array WHERE hasAllTokens(s, 'ERROR') SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_text_array;

-- Array needles are taken as they are: the replicas use the index for the rewritten function as well.
SELECT count(), sum(k) FROM t_text_lower WHERE hasAnyTokens(s, ['error', 'ERROR']) SETTINGS force_data_skipping_indices = 'idx';

-- An index on map values keeps the read local: the rewrite gives the function an array needle. The direct read of a map
-- value is only a hint, so it needs `query_plan_text_index_add_hint`: without the direct read the read is shipped, and the
-- replicas do not match the rewritten function to the index, the same as before this change.
DROP TABLE IF EXISTS t_text_map;
CREATE TABLE t_text_map (k UInt64, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_map SELECT number, map('key', if(number % 3 = 0, 'disk error', 'all good')) FROM numbers(100000);
SELECT count(), sum(k) FROM t_text_map WHERE hasAllTokens(m['key'], 'error')
SETTINGS force_data_skipping_indices = 'idx', query_plan_text_index_add_hint = 1;
DROP TABLE t_text_map;

-- A function written on `lower(s)` without the tokenizer of the index uses its own tokenizer, not the one of the index.
DROP TABLE IF EXISTS t_text_ngrams;
CREATE TABLE t_text_ngrams (k UInt64, s String, INDEX idx s TYPE text(tokenizer = ngrams(3), preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_text_ngrams VALUES (1, 'Disk ERROR'), (2, 'all good');
SELECT groupArray(k) FROM t_text_ngrams WHERE hasAnyTokens(lower(s), ['error']);
SELECT groupArray(k) FROM t_text_ngrams WHERE NOT hasAnyTokens(lower(s), ['error']);
SELECT groupArray(k) FROM t_text_ngrams WHERE hasAnyTokens(lower(s), ['error']) SETTINGS use_skip_indexes = 0;
DROP TABLE t_text_ngrams;

-- The function on the preprocessed `Nullable` column is not read directly: the direct read does not keep the NULLs.
DROP TABLE IF EXISTS t_text_nullable;
CREATE TABLE t_text_nullable (k UInt8, s Nullable(String), INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_text_nullable VALUES (1, NULL), (2, 'ERROR'), (3, 'ok');
SELECT groupArray(k) FROM t_text_nullable WHERE NOT hasToken(lower(s), 'error');
SELECT groupArray(k) FROM t_text_nullable WHERE NOT hasToken(lower(s), 'error') SETTINGS enable_parallel_replicas = 0;
DROP TABLE t_text_nullable;

SELECT 'without parallel replicas';
SELECT count(), sum(k) FROM t_text WHERE hasToken(s, 'error') SETTINGS enable_parallel_replicas = 0;
SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(s, 'ERROR') SETTINGS enable_parallel_replicas = 0;
SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(lower(s), 'ERROR') SETTINGS enable_parallel_replicas = 0;

-- Each replica reads with the virtual column of the text index, which it logs in its optimized plan.
SYSTEM FLUSH LOGS query_log, text_log;
SELECT 'direct read on the replicas';
SELECT count() > 0, min(message LIKE '%\_\_text\_index\_idx\_hasToken\_%')
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND message LIKE 'Deserialized Query Plan:%'
    AND query_id IN (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type = 'QueryFinish' AND NOT is_initial_query
            AND initial_query_id IN (
                SELECT query_id FROM system.query_log
                WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
                    AND current_database = currentDatabase() AND log_comment = '06135_replicas' AND type = 'QueryFinish' AND is_initial_query));

DROP TABLE t_text;
DROP TABLE t_text_lower;
