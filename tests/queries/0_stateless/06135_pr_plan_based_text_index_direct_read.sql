-- Plan-based parallel replicas distribute a read that uses direct read from a text index: the initiator ships the filters of the
-- read as written, and each replica rewrites them for the index and applies the direct read when it optimizes the plan.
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

-- The replicas rewrite the filters of the read as a single server does, so every kind of text index is used there:
-- another preprocessor, an array column, map values, a `Nullable` column. `force_data_skipping_indices` checks it.
DROP TABLE IF EXISTS t_text_reverse;
CREATE TABLE t_text_reverse (k UInt64, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = reverse(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_reverse SELECT number, if(number % 3 = 0, 'Disk ERROR on node', 'all good') FROM numbers(100000);
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_text_reverse WHERE hasToken(s, 'ERROR')) WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT count(), sum(k) FROM t_text_reverse WHERE hasToken(s, 'ERROR') SETTINGS force_data_skipping_indices = 'idx', log_comment = '06135_replicas';
DROP TABLE t_text_reverse;

DROP TABLE IF EXISTS t_text_array;
CREATE TABLE t_text_array (k UInt64, s Array(String), INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_array SELECT number, [if(number % 3 = 0, 'Disk ERROR on node', 'all good')] FROM numbers(100000);
SELECT count(), sum(k) FROM t_text_array WHERE hasAllTokens(s, 'ERROR') SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_text_array;

SELECT count(), sum(k) FROM t_text_lower WHERE hasAnyTokens(s, ['error', 'ERROR']) SETTINGS force_data_skipping_indices = 'idx';

-- Also without the direct read: the direct read of a map value is only a hint, which `query_plan_text_index_add_hint` turns off.
DROP TABLE IF EXISTS t_text_map;
CREATE TABLE t_text_map (k UInt64, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_map SELECT number, map('key', if(number % 3 = 0, 'disk error', 'all good')) FROM numbers(100000);
SELECT count(), sum(k) FROM t_text_map WHERE hasAllTokens(m['key'], 'error') SETTINGS force_data_skipping_indices = 'idx';
SELECT count(), sum(k) FROM t_text_map WHERE hasAllTokens(m['key'], 'error')
SETTINGS force_data_skipping_indices = 'idx', query_plan_text_index_add_hint = 0;
DROP TABLE t_text_map;

-- Two text filters above the read, kept apart: both are shipped with it, so both are rewritten by the replicas.
DROP TABLE IF EXISTS t_text_two;
CREATE TABLE t_text_two
(
    k UInt64, a String, b String,
    INDEX ia a TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX ib b TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = reverse(b))
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_two SELECT number, if(number % 2 = 0, 'keep', 'skip'), if(number % 3 = 0, 'ERROR', 'ok') FROM numbers(100000);
SELECT count(), sum(k) FROM (SELECT * FROM t_text_two WHERE hasToken(a, 'keep')) WHERE hasToken(b, 'ERROR')
SETTINGS query_plan_merge_filters = 0, query_plan_filter_push_down = 0, enable_optimize_predicate_expression = 0,
    force_data_skipping_indices = 'ib';
DROP TABLE t_text_two;

-- The PREWHERE of a read is chosen after the rewrite, as on a single server, also for a read that stays local (a table that
-- is not replicated, without `parallel_replicas_for_non_replicated_merge_tree`): both conjuncts are read directly.
SELECT
    (SELECT count() FROM (EXPLAIN actions = 1 SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(s, 'error') AND (hasToken(s, 'disk') OR k < 10)
        SETTINGS parallel_replicas_for_non_replicated_merge_tree = 0) WHERE explain LIKE '%\_\_text\_index\_idx\_hasToken\_%')
    = (SELECT count() FROM (EXPLAIN actions = 1 SELECT count(), sum(k) FROM t_text_lower WHERE hasToken(s, 'error') AND (hasToken(s, 'disk') OR k < 10)
        SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%\_\_text\_index\_idx\_hasToken\_%');

-- The split of parallel replicas is lifted above the filters of the read, so when the read is not shipped after all (here a
-- non-deterministic `IN` set cannot be shipped), they are rewritten for the index as on a single server: the function gives
-- the answer of the index (`lower`) and is read directly.
DROP TABLE IF EXISTS t_text_case;
CREATE TABLE t_text_case (k UInt64, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_text_case SELECT number, multiIf(number % 3 = 0, 'disk ERROR', number % 3 = 1, 'disk error', 'disk Error') FROM numbers(30000);
SELECT count() FROM t_text_case WHERE hasToken(s, 'ERROR') AND intHash64(k) NOT IN (SELECT intHash64(toUInt64(rand() % 1) + 1000000000) FROM numbers(1));
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t_text_case
    WHERE hasToken(s, 'ERROR') AND intHash64(k) NOT IN (SELECT intHash64(toUInt64(rand() % 1) + 1000000000) FROM numbers(1)))
WHERE explain LIKE '%\_\_text\_index\_idx\_hasToken\_%';
DROP TABLE t_text_case;

-- A function written on `lower(s)` without the tokenizer of the index uses its own tokenizer, not the one of the index.
DROP TABLE IF EXISTS t_text_ngrams;
CREATE TABLE t_text_ngrams (k UInt64, s String, INDEX idx s TYPE text(tokenizer = ngrams(3), preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_text_ngrams VALUES (1, 'Disk ERROR'), (2, 'all good');
SELECT groupArray(k) FROM t_text_ngrams WHERE hasAnyTokens(lower(s), ['error']);
SELECT groupArray(k) FROM t_text_ngrams WHERE NOT hasAnyTokens(lower(s), ['error']);
SELECT groupArray(k) FROM t_text_ngrams WHERE hasAnyTokens(lower(s), ['error']) SETTINGS use_skip_indexes = 0;
DROP TABLE t_text_ngrams;

-- A `Nullable` column: the same rows as without parallel replicas.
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
