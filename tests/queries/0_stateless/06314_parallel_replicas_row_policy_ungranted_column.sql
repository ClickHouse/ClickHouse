-- A row policy whose filter reads a column the reader may not select must not fail the read with parallel replicas.

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};
CREATE TABLE t (id UInt64, name String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 'a', 'x1'), (2, 'b', 'y2');
GRANT SELECT(id, name) ON t TO {CLICKHOUSE_DATABASE:Identifier};
-- `TO {param}` does not parse in CREATE ROW POLICY; the policy is per table, so TO ALL is per test database
CREATE ROW POLICY p ON t USING startsWith(secret, 'x') TO ALL;
-- serialize_query_plan = 0: custom key does not support it, and a replica of a shipped plan checks the policy's columns too
SET enable_parallel_replicas = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
-- query-based, both local plan modes
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, name FROM t ORDER BY id SETTINGS parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, name FROM t ORDER BY id SETTINGS parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 1;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count() FROM t SETTINGS parallel_replicas_plan_based = 0;
-- custom key
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, name FROM t ORDER BY id SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id';
-- the reader still cannot read the column, and an additional_table_filters over it is still rejected
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT secret FROM t SETTINGS parallel_replicas_plan_based = 0; -- { serverError ACCESS_DENIED }
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id FROM t SETTINGS parallel_replicas_plan_based = 0, additional_table_filters = {'t': 'secret != \'\''}; -- { serverError ACCESS_DENIED }
DROP ROW POLICY p ON t;
-- the only policy is over an ALIAS column whose source the reader lacks
ALTER TABLE t ADD COLUMN secret_head String ALIAS substring(secret, 1, 1);
CREATE ROW POLICY pa ON t USING secret_head = 'x' TO ALL;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, name FROM t ORDER BY id SETTINGS parallel_replicas_plan_based = 0;
-- the policy reads an ALIAS that the query reaches through another ALIAS; the reader may not select that ALIAS
ALTER TABLE t ADD COLUMN secret_tag String ALIAS concat(secret_head, '#');
GRANT SELECT(secret, secret_tag) ON t TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT secret_head FROM t SETTINGS parallel_replicas_plan_based = 0; -- { serverError ACCESS_DENIED }
-- secret_tag reads secret_head, so it needs the grant on it
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, secret_tag FROM t ORDER BY id SETTINGS parallel_replicas_plan_based = 0; -- { serverError ACCESS_DENIED }
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, secret_tag FROM t ORDER BY id SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id'; -- { serverError ACCESS_DENIED }
GRANT SELECT(secret_head) ON t TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, secret_tag FROM t ORDER BY id SETTINGS parallel_replicas_plan_based = 0;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, secret_tag FROM t ORDER BY id SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id';
DROP ROW POLICY pa ON t;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
DROP TABLE t;
