-- Parallel replicas with a custom key split the rows of the main table only. A subquery outside of `FROM`
-- must be read in full, whether its table has the key column (`x`) or not (`y`).

DROP TABLE IF EXISTS vm;
DROP TABLE IF EXISTS vx;
DROP TABLE IF EXISTS xe;
DROP TABLE IF EXISTS x;
DROP TABLE IF EXISTS y;
DROP TABLE IF EXISTS o;
CREATE TABLE xe (k UInt32, v Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE x (k UInt32, v Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE y (k UInt32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE o (k UInt32, v Int64) ENGINE = MergeTree ORDER BY k;
CREATE VIEW vx AS SELECT k, v FROM x;
CREATE VIEW vm SQL SECURITY INVOKER AS SELECT max(v) AS m FROM x SETTINGS enable_parallel_replicas = 1;
INSERT INTO x SELECT number % 23, number FROM numbers(1000);
INSERT INTO y VALUES (1), (2);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'v',
    parallel_replicas_for_queries_with_multiple_tables = 1, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;

SELECT 'IN subquery, empty main table';
SELECT count() FROM xe WHERE k IN (SELECT k FROM y);

SELECT 'IN table';
SELECT count() FROM numbers(10) WHERE number IN y;

SELECT 'JOIN with a subquery';
SELECT count() FROM x AS a JOIN (SELECT * FROM y WHERE k > 1) AS b ON a.k = b.k;

SELECT 'correlated EXISTS';
SELECT count() FROM numbers(10) AS n WHERE EXISTS (SELECT 1 FROM y WHERE y.k = n.number);

SELECT 'GLOBAL IN table';
SELECT count() FROM (SELECT k FROM cluster('test_cluster_one_shard_three_replicas_localhost', currentDatabase(), x) WHERE k GLOBAL IN y);

SELECT 'aggregation in an IN subquery';
SELECT number FROM numbers(1000) WHERE number IN (SELECT max(v) FROM x);

SELECT 'aggregation in a JOIN subquery';
SELECT a.k, b.c FROM y AS a JOIN (SELECT k, count() AS c FROM x GROUP BY k) AS b ON a.k = b.k ORDER BY a.k;

SELECT 'view whose query enables parallel replicas';
SELECT number FROM numbers(1000) WHERE number IN (SELECT m FROM vm);
SELECT number FROM numbers(1000) WHERE number IN (SELECT * FROM view(SELECT max(v) FROM x SETTINGS enable_parallel_replicas = 1));
SELECT number FROM numbers(1000) JOIN vm ON number = m;
SELECT m FROM vm ARRAY JOIN [1];
SELECT (SELECT m FROM vm);
SELECT number FROM numbers(1000) WHERE number IN (SELECT * FROM view(
    SELECT max(v) FROM x SETTINGS enable_parallel_replicas = 1, parallel_replicas_mode = 'custom_key_sampling')); -- { serverError BAD_ARGUMENTS }

SELECT 'nested query without parallel replicas, the key comes from the query around it';
WITH c AS (SELECT max(v) AS m FROM x)
SELECT * FROM (SELECT number FROM numbers(1000) WHERE number IN c SETTINGS enable_parallel_replicas = 0);
WITH c AS MATERIALIZED (SELECT max(v) AS m FROM x)
SELECT * FROM (SELECT number FROM numbers(1000) WHERE number IN c SETTINGS enable_parallel_replicas = 0) SETTINGS enable_materialized_cte = 1;
WITH c AS (SELECT max(v) AS m FROM x)
SELECT * FROM (SELECT number FROM numbers(1000) WHERE number IN c SETTINGS parallel_replicas_mode = 'read_tasks');
WITH c AS (SELECT max(v) AS m FROM x)
SELECT * FROM (SELECT number FROM c JOIN numbers(1000) ON number = m SETTINGS enable_parallel_replicas = 0);
WITH c AS (SELECT k FROM y)
SELECT * FROM (SELECT count() FROM numbers(10) AS n WHERE EXISTS (SELECT 1 FROM c WHERE c.k = n.number) SETTINGS enable_parallel_replicas = 0);
SELECT * FROM (SELECT number FROM numbers(1000) WHERE number IN vm SETTINGS enable_parallel_replicas = 0);
SELECT * FROM (SELECT (SELECT m FROM vm) SETTINGS enable_parallel_replicas = 0);

SELECT 'subquery in FROM is still split under ARRAY JOIN';
SELECT count() > 0 FROM (EXPLAIN SELECT k FROM (SELECT k FROM x) ARRAY JOIN [1]) WHERE explain ILIKE '%ReadFromRemote%';

SELECT 'CTE in FROM of such a query is still split';
SELECT count() > 0 FROM (EXPLAIN WITH c AS (SELECT k FROM x) SELECT * FROM (SELECT k FROM c SETTINGS enable_parallel_replicas = 0))
WHERE explain ILIKE '%ReadFromRemote%';

SELECT 'subquery that reads by tasks is still parallel';
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM numbers(1000) JOIN (SELECT v FROM x SETTINGS parallel_replicas_mode = 'read_tasks') AS b ON number = v
SETTINGS parallel_replicas_plan_based = 0, parallel_replicas_min_number_of_rows_per_replica = 0, parallel_replicas_local_plan = 0)
WHERE explain ILIKE '%ReadFromRemote%';

SELECT 'materialized CTE in IN, the main table is a view';
WITH c AS MATERIALIZED (SELECT k FROM y) SELECT count() FROM (SELECT k FROM vx WHERE k IN c OR k + 1 IN c) SETTINGS enable_materialized_cte = 1;

SELECT 'materialized CTE with its own setting is still split';
SELECT countIf(explain ILIKE '%ReadFromRemote%') > 0
FROM (EXPLAIN WITH c AS MATERIALIZED (SELECT k FROM x WHERE v < 3 SETTINGS enable_parallel_replicas = 2)
      SELECT count() FROM (SELECT k FROM vx WHERE k IN c OR k + 1 IN c)
      SETTINGS enable_parallel_replicas = 0, enable_materialized_cte = 1, use_index_for_in_with_subqueries = 0);

SELECT 'IN subquery over a table with the key column, two shards';
SELECT count() FROM (SELECT k FROM cluster('test_cluster_two_shard_three_replicas_localhost', currentDatabase(), x) WHERE k IN (SELECT k FROM x WHERE v < 3));

SELECT 'custom_key_range, JOIN with a subquery';
SELECT count() FROM x AS a JOIN (SELECT * FROM y WHERE k > 1) AS b ON a.k = b.k
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'toUInt32(v)';

SELECT 'custom_key_range, aggregation in an IN subquery';
SELECT number FROM numbers(1000) WHERE number IN (SELECT max(v) FROM x)
SETTINGS parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'toUInt32(v)';

SELECT 'INSERT SELECT from input()';
INSERT INTO o SELECT a.k, 1 FROM input('k UInt32') AS a JOIN (SELECT k FROM y) AS b ON a.k = b.k FORMAT Values (1), (2), (3);
INSERT INTO o SELECT k, 2 FROM input('k UInt32') AS a WHERE EXISTS (SELECT 1 FROM y WHERE y.k = a.k) FORMAT Values (1), (2), (3);
INSERT INTO o SELECT k, 3 FROM input('k UInt32') AS a JOIN vm ON k = m FORMAT Values (997), (998), (999);
SELECT k, v FROM o ORDER BY v, k;

SELECT 'the main table is still split';
SELECT count() > 0 FROM (EXPLAIN SELECT k FROM x WHERE k IN (SELECT k FROM y)) WHERE explain ILIKE '%ReadFromRemote%';

SELECT 'JOIN when parallel replicas are required';
SELECT count() FROM x AS a JOIN (SELECT * FROM y WHERE k > 1) AS b ON a.k = b.k SETTINGS enable_parallel_replicas = 2; -- { serverError SUPPORT_IS_DISABLED }

SELECT 'IN subquery in a row policy';
CREATE ROW POLICY p ON x USING k IN (SELECT k FROM {CLICKHOUSE_DATABASE:Identifier}.y) TO ALL;
SELECT count() FROM (SELECT k FROM x);
DROP ROW POLICY p ON x;

DROP TABLE vm;
DROP TABLE vx;
DROP TABLE o;
DROP TABLE y;
DROP TABLE x;
DROP TABLE xe;
