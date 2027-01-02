-- Tags: shard
-- `dictGet` and `joinGet` can return another value later in the query, but not within one execution. So a shard still uses
-- a condition of `HAVING` on a grouping key for the primary key analysis, and a function of a grouping key is calculated
-- for the groups and not for the rows.
SET enable_parallel_replicas = 0, prefer_localhost_replica = 0, serialize_query_plan = 0;
SET optimize_inverse_dictionary_lookup = 0, optimize_group_by_function_keys = 1, optimize_aggregators_of_group_by_keys = 1, optimize_limit_by_function_keys = 1;
SET group_by_use_nulls = 0;

CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number % 100 FROM numbers(1000);
CREATE DICTIONARY d (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, number * 10 AS v FROM numbers(100)')) LIFETIME(0) LAYOUT(HASHED());
CREATE TABLE j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
INSERT INTO j SELECT number, number * 10 FROM numbers(100);

-- The primary key is used on the shards only if the condition `k = 5` is moved before the aggregation.
SELECT '-- HAVING on shards';
SELECT k, dictGet({CLICKHOUSE_DATABASE:String} || '.d', 'v', k), count() FROM remote('127.0.0.{1,2}', currentDatabase(), t)
GROUP BY k HAVING k = 5 SETTINGS force_primary_key = 1;
SELECT k, sum(joinGet({CLICKHOUSE_DATABASE:String} || '.j', 'v', k)) FROM remote('127.0.0.{1,2}', currentDatabase(), t)
GROUP BY k HAVING k = 5 SETTINGS force_primary_key = 1;
SELECT k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t)
GROUP BY k HAVING k < 5 AND dictGet({CLICKHOUSE_DATABASE:String} || '.d', 'v', k) = 30 SETTINGS force_primary_key = 1;
SELECT k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t)
GROUP BY k HAVING k < 5 AND joinGet({CLICKHOUSE_DATABASE:String} || '.j', 'v', k) = 30 SETTINGS force_primary_key = 1;

SELECT '-- functions of the keys';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, dictGet('d', 'v', k) AS v, count() FROM t GROUP BY k, v;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, joinGet('j', 'v', k) AS v, count() FROM t GROUP BY k, v;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, any(dictGet('d', 'v', k)), max(joinGet('j', 'v', k)) FROM t GROUP BY k;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k FROM t LIMIT 1 BY k, dictGet('d', 'v', k);

DROP TABLE j;
DROP DICTIONARY d;
DROP TABLE t;
