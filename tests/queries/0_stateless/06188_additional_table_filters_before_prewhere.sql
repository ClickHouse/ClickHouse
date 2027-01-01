-- Tags: no-fasttest
-- `additional_table_filters` run inside the read before the conditions of the query, after the row policy.
-- A condition of the query never sees a row that the filter excludes, and the filter never sees a row that the
-- row policy excludes. No-fasttest: the `Parquet` case.


DROP TABLE IF EXISTS t_06188;
DROP TABLE IF EXISTS t_06188_policy;
DROP TABLE IF EXISTS t_06188_flag;
DROP TABLE IF EXISTS t_06188_flag_memory;
DROP TABLE IF EXISTS t_06188_memory;
DROP TABLE IF EXISTS t_06188_memory_default;
DROP TABLE IF EXISTS t_06188_child_1;
DROP TABLE IF EXISTS t_06188_child_2;
DROP TABLE IF EXISTS t_06188_child_memory;
DROP TABLE IF EXISTS t_06188_merge;
DROP TABLE IF EXISTS t_06188_merge_memory;
DROP TABLE IF EXISTS t_06188_buffer;
DROP TABLE IF EXISTS t_06188_buffer_destination;
DROP TABLE IF EXISTS t_06188_final;
DROP TABLE IF EXISTS t_06188_projection;
DROP TABLE IF EXISTS t_06188_stateful;
DROP TABLE IF EXISTS t_06188_qcc;
DROP TABLE IF EXISTS t_06188_parquet;
DROP TABLE IF EXISTS t_06188_distributed;
DROP TABLE IF EXISTS t_06188_log;
DROP VIEW IF EXISTS v_06188;
DROP ROW POLICY IF EXISTS policy_06188 ON t_06188, t_06188_policy, t_06188_flag, t_06188_flag_memory, t_06188_memory, t_06188_child_1, t_06188_child_memory, t_06188_buffer, t_06188_final, t_06188_projection, t_06188_stateful, t_06188_parquet;

CREATE TABLE t_06188 (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06188 VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026'), (424243, 'HIDDEN_BY_POLICY');

SELECT 'additional_table_filters alone, conversion error';
SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT count() FROM t_06188 WHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};

SELECT 'additional_table_filters alone, throwIf over a hidden row and over an absent row';
SELECT count() FROM t_06188 PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT count() FROM t_06188 PREWHERE throwIf(id = 777777) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT count() FROM t_06188 PREWHERE throwIf(bitTest(id, 1)) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};

SELECT 'additional_table_filters in the read';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, parallel_replicas_plan_based = 0) WHERE explain ILIKE '%Row level filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, parallel_replicas_plan_based = 0) WHERE explain ILIKE '%additional filter%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, parallel_replicas_plan_based = 0) WHERE explain ILIKE '%Prewhere filter%';

-- The row policy hides the third row, `additional_table_filters` the second.
CREATE ROW POLICY policy_06188 ON t_06188 USING id != 424243 TO CURRENT_USER;

SELECT 'row policy and additional_table_filters';
SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT count() FROM t_06188 PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT count() FROM t_06188 PREWHERE throwIf(bitTest(id, 1)) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};
SELECT groupArray(id) FROM t_06188 SETTINGS additional_table_filters = {'t_06188': 'id != 424242'};

SELECT 'row policy, then additional_table_filters, as two steps';
SELECT
    countIf(trim(explain) = 'Row level filter (row policy)'),
    countIf(trim(explain) = 'Row level filter'),
    maxIf(n, explain ILIKE '%424243%') < minIf(n, trim(explain) = 'Row level filter')
FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN pretty = 0, compact = 0, actions = 1 SELECT count() FROM t_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, parallel_replicas_plan_based = 0));

DROP ROW POLICY policy_06188 ON t_06188;

-- `additional_table_filters` that can throw never see the rows the row policy hides.
CREATE TABLE t_06188_policy (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06188_policy VALUES (0, '0'), (1, '1'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
CREATE ROW POLICY policy_06188 ON t_06188_policy USING id != 424242 TO CURRENT_USER;

SELECT 'row policy, then throwing additional_table_filters';
SELECT count() FROM t_06188_policy SETTINGS additional_table_filters = {'t_06188_policy': 'toUInt64(tenant_value) >= 0'}, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06188_policy SETTINGS additional_table_filters = {'t_06188_policy': 'throwIf(id = 424242) = 0'}, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06188_policy PREWHERE id >= 0 SETTINGS additional_table_filters = {'t_06188_policy': 'throwIf(id = 424242) = 0'}, short_circuit_function_evaluation = 'disable';
DROP ROW POLICY policy_06188 ON t_06188_policy;

SELECT 'row policy that is a column, additional_table_filters over the same column';
CREATE TABLE t_06188_flag (id UInt32, allowed UInt8) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_06188_flag_memory (id UInt32, allowed UInt8) ENGINE = Memory;
INSERT INTO t_06188_flag VALUES (0, 0), (1, 1), (2, 2);
INSERT INTO t_06188_flag_memory VALUES (0, 0), (1, 1), (2, 2);
CREATE ROW POLICY policy_06188 ON t_06188_flag, t_06188_flag_memory USING allowed TO CURRENT_USER;
SELECT count() FROM t_06188_flag SETTINGS additional_table_filters = {'t_06188_flag': 'allowed > 0'};
SELECT groupArray((id, allowed)) FROM t_06188_flag PREWHERE id > 0 SETTINGS additional_table_filters = {'t_06188_flag': 'allowed > 1'};
SELECT count() FROM t_06188_flag_memory SETTINGS additional_table_filters = {'t_06188_flag_memory': 'allowed > 0'};
SELECT groupArray((id, allowed)) FROM t_06188_flag_memory PREWHERE id > 0 SETTINGS additional_table_filters = {'t_06188_flag_memory': 'allowed > 1'};
DROP ROW POLICY policy_06188 ON t_06188_flag, t_06188_flag_memory;

SELECT 'Memory';
CREATE TABLE t_06188_memory (id UInt32, tenant_value String) ENGINE = Memory;
INSERT INTO t_06188_memory VALUES (0, '0'), (1, '1'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026'), (424243, 'HIDDEN_BY_POLICY');
SELECT count() FROM t_06188_memory PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188_memory': 'id = 0'};
SELECT count() FROM t_06188_memory PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188_memory': 'id = 0'};
CREATE ROW POLICY policy_06188 ON t_06188_memory USING id < 424242 TO CURRENT_USER;
SELECT count() FROM t_06188_memory PREWHERE throwIf(id = 1) = 0 SETTINGS additional_table_filters = {'t_06188_memory': 'id = 0'};
SELECT count() FROM t_06188_memory SETTINGS additional_table_filters = {'t_06188_memory': 'toUInt64(tenant_value) >= 0'}, short_circuit_function_evaluation = 'disable';
DROP ROW POLICY policy_06188 ON t_06188_memory;

SELECT 'Memory, a column that the read cannot filter by';
CREATE TABLE t_06188_memory_default (id UInt32, tenant_value String, d UInt32 DEFAULT id) ENGINE = Memory;
INSERT INTO t_06188_memory_default (id, tenant_value) VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
SELECT count() FROM t_06188_memory_default SETTINGS additional_table_filters = {'t_06188_memory_default': 'd = 0'};
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_06188_memory_default SETTINGS additional_table_filters = {'t_06188_memory_default': 'd = 0'}, parallel_replicas_plan_based = 0) WHERE explain ILIKE '%additional filter%';

SELECT 'Merge';
CREATE TABLE t_06188_child_1 (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_06188_child_2 (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06188_child_1 VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
INSERT INTO t_06188_child_2 VALUES (1, '1'), (424243, 'TENANT3_API_KEY_SK_LIVE_2026');
CREATE TABLE t_06188_merge (id UInt32, tenant_value String) ENGINE = Merge(currentDatabase(), '^t_06188_child_[12]$');
SELECT count() FROM t_06188_merge PREWHERE throwIf(id >= 424242) = 0 SETTINGS additional_table_filters = {'t_06188_merge': 'id < 424242'};
SELECT count() FROM t_06188_merge PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188_merge': 'id < 424242'};
CREATE ROW POLICY policy_06188 ON t_06188_child_1 USING id != 424242 TO CURRENT_USER;
SELECT count() FROM t_06188_merge SETTINGS additional_table_filters = {'t_06188_merge': 'throwIf(id = 424242) = 0'}, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06188_merge PREWHERE throwIf(id = 424243) = 0 SETTINGS additional_table_filters = {'t_06188_merge': 'throwIf(id = 424242) = 0 AND id != 424243'}, short_circuit_function_evaluation = 'disable';
DROP ROW POLICY policy_06188 ON t_06188_child_1;

SELECT 'Merge, a child policy that the read cannot apply';
CREATE TABLE t_06188_child_memory (id UInt32, tenant_value String, d UInt32 DEFAULT id) ENGINE = Memory;
INSERT INTO t_06188_child_memory (id, tenant_value) VALUES (2, '2'), (3, '3'), (424244, 'TENANT4_API_KEY_SK_LIVE_2026');
CREATE TABLE t_06188_merge_memory (id UInt32, tenant_value String) ENGINE = Merge(currentDatabase(), '^t_06188_child_memory$');
CREATE ROW POLICY policy_06188 ON t_06188_child_memory USING d != 424244 TO CURRENT_USER;
SELECT groupArray(id) FROM t_06188_merge_memory SETTINGS additional_table_filters = {'t_06188_merge_memory': 'id != 3'};
DROP ROW POLICY policy_06188 ON t_06188_child_memory;

SELECT 'Buffer';
CREATE TABLE t_06188_buffer_destination (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_06188_buffer (id UInt32, tenant_value String) ENGINE = Buffer(currentDatabase(), t_06188_buffer_destination, 1, 100000, 100000, 1000000, 1000000, 100000000, 100000000);
INSERT INTO t_06188_buffer_destination VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
INSERT INTO t_06188_buffer VALUES (1, '1'), (424243, 'TENANT3_API_KEY_SK_LIVE_2026');
SELECT count() FROM t_06188_buffer PREWHERE throwIf(id >= 424242) = 0 SETTINGS additional_table_filters = {'t_06188_buffer': 'id < 424242'};
CREATE ROW POLICY policy_06188 ON t_06188_buffer USING id < 424242 TO CURRENT_USER;
SELECT count() FROM t_06188_buffer SETTINGS additional_table_filters = {'t_06188_buffer': 'toUInt64(tenant_value) >= 0'}, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06188_buffer PREWHERE throwIf(id = 1) = 0 SETTINGS additional_table_filters = {'t_06188_buffer': 'id = 0'};
DROP ROW POLICY policy_06188 ON t_06188_buffer;

SELECT 'FINAL';
CREATE TABLE t_06188_final (k UInt32, ver UInt32, f UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
INSERT INTO t_06188_final VALUES (1, 1, 1);
INSERT INTO t_06188_final VALUES (1, 2, 0);
SELECT count() FROM t_06188_final FINAL SETTINGS additional_table_filters = {'t_06188_final': 'f = 1'}, apply_row_policy_after_final = 1;
CREATE ROW POLICY policy_06188 ON t_06188_final USING k > 0 TO CURRENT_USER;
SELECT count() FROM t_06188_final FINAL SETTINGS additional_table_filters = {'t_06188_final': 'f = 1'}, apply_row_policy_after_final = 1;
SELECT count() FROM t_06188_final FINAL SETTINGS additional_table_filters = {'t_06188_final': 'f = 1'}, apply_row_policy_after_final = 0;
DROP ROW POLICY policy_06188 ON t_06188_final;
SELECT count() FROM t_06188_final FINAL SETTINGS additional_table_filters = {'t_06188_final': 'f = 1'}, apply_row_policy_after_final = 0;
CREATE ROW POLICY policy_06188 ON t_06188_final USING f = 1 TO CURRENT_USER;
SELECT count() FROM t_06188_final FINAL SETTINGS additional_table_filters = {'t_06188_final': 'k = 1'}, apply_row_policy_after_final = 0;
SELECT count() FROM t_06188_final FINAL SETTINGS apply_row_policy_after_final = 0;
DROP ROW POLICY policy_06188 ON t_06188_final;

SELECT 'remote';
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_06188) AS r PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'r': 'id = 0'}, serialize_query_plan = 1;
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_06188) AS r PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'r': 'id = 0'}, serialize_query_plan = 0;

SELECT 'remote, serialized plan, the filter of a subquery';
SELECT sum(r.id + c) FROM remote('127.0.0.1', currentDatabase(), t_06188_flag) AS r CROSS JOIN (SELECT count() AS c FROM t_06188 PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable';
SELECT sum(r.id + c) FROM remote('127.0.0.1', currentDatabase(), t_06188_flag) AS r CROSS JOIN (SELECT count() AS c FROM t_06188_memory PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188_memory': 'id = 0'}) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable';
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_06188_flag) AS r WHERE id IN (SELECT id FROM t_06188 PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable';
-- The key has no database: the shard gets the filter in the plan and does not look up the setting.
SELECT sum(r.id + c) FROM remote('127.0.0.1', currentDatabase(), t_06188_flag) AS r CROSS JOIN (SELECT count() AS c FROM t_06188) SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, serialize_query_plan = 1, prefer_localhost_replica = 0;
-- The row policy, then the filter, then the condition.
CREATE ROW POLICY policy_06188 ON t_06188_policy USING id != 424242 TO CURRENT_USER;
SELECT sum(r.id + c) FROM remote('127.0.0.1', currentDatabase(), t_06188_flag) AS r CROSS JOIN (SELECT count() AS c FROM t_06188_policy PREWHERE throwIf(id = 1) = 0 SETTINGS additional_table_filters = {'t_06188_policy': 'toUInt64(tenant_value) = 0'}) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable';
DROP ROW POLICY policy_06188 ON t_06188_policy;

SELECT 'remote, serialized plan, the table of the shard';
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_06188_final) FINAL SETTINGS additional_table_filters = {'t_06188_final': 'f = 1'}, apply_row_policy_after_final = 0, serialize_query_plan = 1, prefer_localhost_replica = 0;
CREATE TABLE t_06188_distributed (id UInt64, tenant_value String) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_06188);
SELECT count() FROM t_06188_distributed PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'}, serialize_query_plan = 1, prefer_localhost_replica = 0;
-- These tables cannot filter in the read.
CREATE TABLE t_06188_log (id UInt32, tenant_value String) ENGINE = Log;
INSERT INTO t_06188_log VALUES (0, '0'), (1, '1');
SELECT groupArray(tenant_value) FROM remote('127.0.0.1', currentDatabase(), t_06188_log) SETTINGS additional_table_filters = {'t_06188_log': 'id = 0'}, serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_06188_merge) SETTINGS additional_table_filters = {'t_06188_merge': 'id IN (SELECT number FROM numbers(2))'}, serialize_query_plan = 1, prefer_localhost_replica = 0;

SELECT 'projection';
CREATE TABLE t_06188_projection (id UInt32, tenant_value String, PROJECTION p (SELECT * ORDER BY tenant_value)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06188_projection VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
SELECT count() FROM t_06188_projection PREWHERE throwIf(id = 424242) = 0 WHERE tenant_value != 'x' SETTINGS additional_table_filters = {'t_06188_projection': 'id = 0'}, enable_multiple_prewhere_read_steps = 0, optimize_use_projections = 1, parallel_replicas_plan_based = 0;
SELECT count() FROM t_06188_projection WHERE throwIf(id = 424242) = 0 AND tenant_value != 'x' SETTINGS additional_table_filters = {'t_06188_projection': 'id = 0'}, optimize_use_projections = 1, parallel_replicas_plan_based = 0;
SELECT groupArray(id) FROM t_06188_projection SETTINGS additional_table_filters = {'t_06188_projection': 'tenant_value = \'0\''}, optimize_use_projections = 1, parallel_replicas_plan_based = 0, force_optimize_projection = 1;
SELECT groupArray(id) FROM t_06188_projection SETTINGS additional_table_filters = {'t_06188_projection': 'tenant_value = \'0\' AND rowNumberInBlock() >= 0'}, optimize_use_projections = 1, parallel_replicas_plan_based = 0, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
CREATE ROW POLICY policy_06188 ON t_06188_projection USING id != 424242 TO CURRENT_USER;
SELECT count() FROM t_06188_projection WHERE tenant_value != 'x' SETTINGS additional_table_filters = {'t_06188_projection': 'throwIf(id = 424242) = 0'}, short_circuit_function_evaluation = 'disable', optimize_use_projections = 1, parallel_replicas_plan_based = 0;
SELECT groupArray(id) FROM t_06188_projection SETTINGS additional_table_filters = {'t_06188_projection': 'tenant_value = \'0\''}, optimize_use_projections = 1, parallel_replicas_plan_based = 0, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
DROP ROW POLICY policy_06188 ON t_06188_projection;

SELECT 'view';
CREATE VIEW v_06188 AS SELECT id, tenant_value FROM t_06188;
SELECT count() FROM v_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'v_06188': 'id = 0'}; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM v_06188 SETTINGS additional_table_filters = {'v_06188': 'id = 0'};
SELECT count() FROM v_06188 PREWHERE toUInt64(tenant_value) >= 0 SETTINGS additional_table_filters = {'t_06188': 'id = 0'};

SELECT 'a row policy with a stateful function runs once';
CREATE TABLE t_06188_stateful (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06188_stateful SELECT number FROM numbers(100);
CREATE ROW POLICY policy_06188 ON t_06188_stateful USING rowNumberInBlock() % 2 = 0 TO CURRENT_USER;
SELECT
    (SELECT count() FROM t_06188_stateful SETTINGS additional_table_filters = {'t_06188_stateful': 'id >= 0'}, max_threads = 1)
    = (SELECT count() FROM t_06188_stateful SETTINGS max_threads = 1);
DROP ROW POLICY policy_06188 ON t_06188_stateful;

SELECT 'query condition cache and a row-dependent filter';
CREATE TABLE t_06188_qcc (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4, index_granularity_bytes = 0;
INSERT INTO t_06188_qcc SELECT number, number FROM numbers(8);
-- Fills the cache: no row of the first granule has x >= 4 (x is not the key, so only the cache can drop that granule).
-- One granule per block, so the cache records the first one.
SELECT count() FROM t_06188_qcc PREWHERE x >= 4 SETTINGS use_query_condition_cache = 1, max_block_size = 4, max_threads = 1, enable_parallel_replicas = 0;
SELECT count() FROM t_06188_qcc PREWHERE x >= 4 SETTINGS use_query_condition_cache = 1, max_block_size = 4, max_threads = 1, enable_parallel_replicas = 0, log_comment = '06188_qcc_primed';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryConditionCacheHits'] > 0 FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = '06188_qcc_primed' AND type = 'QueryFinish';
-- The filter sees the rows of the read whether the cache is warm or not, and drops some of the 4 rows that PREWHERE keeps.
SELECT cold = warm, cold < 4 FROM
(
    SELECT
        (SELECT count() FROM t_06188_qcc PREWHERE x >= 4 SETTINGS additional_table_filters = {'t_06188_qcc': 'rowNumberInBlock() < 2'}, use_query_condition_cache = 0, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000000, parallel_replicas_plan_based = 0) AS cold,
        (SELECT count() FROM t_06188_qcc PREWHERE x >= 4 SETTINGS additional_table_filters = {'t_06188_qcc': 'rowNumberInBlock() < 2'}, use_query_condition_cache = 1, max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 1000000000, parallel_replicas_plan_based = 0) AS warm
);

SELECT 'Parquet';
CREATE TABLE t_06188_parquet (id UInt32, tenant_value String) ENGINE = File(Parquet);
INSERT INTO t_06188_parquet VALUES (0, '0'), (1, '1'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
SELECT count() FROM t_06188_parquet PREWHERE throwIf(id = 424242) = 0 SETTINGS additional_table_filters = {'t_06188_parquet': 'id < 424242'};
CREATE ROW POLICY policy_06188 ON t_06188_parquet USING id != 424242 TO CURRENT_USER;
SELECT count() FROM t_06188_parquet SETTINGS additional_table_filters = {'t_06188_parquet': 'toUInt64(tenant_value) >= 0'}, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06188_parquet PREWHERE throwIf(id = 1) = 0 SETTINGS additional_table_filters = {'t_06188_parquet': 'id = 0'};
DROP ROW POLICY policy_06188 ON t_06188_parquet;

DROP VIEW v_06188;
DROP TABLE t_06188;
DROP TABLE t_06188_policy;
DROP TABLE t_06188_flag;
DROP TABLE t_06188_flag_memory;
DROP TABLE t_06188_memory;
DROP TABLE t_06188_memory_default;
DROP TABLE t_06188_merge;
DROP TABLE t_06188_merge_memory;
DROP TABLE t_06188_child_1;
DROP TABLE t_06188_child_2;
DROP TABLE t_06188_child_memory;
DROP TABLE t_06188_buffer;
DROP TABLE t_06188_buffer_destination;
DROP TABLE t_06188_final;
DROP TABLE t_06188_projection;
DROP TABLE t_06188_stateful;
DROP TABLE t_06188_qcc;
DROP TABLE t_06188_parquet;
DROP TABLE t_06188_distributed;
DROP TABLE t_06188_log;
