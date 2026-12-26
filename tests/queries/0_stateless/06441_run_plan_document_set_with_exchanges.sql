-- The plan of a set of an `IN` runs with the exchanges that the document gives it, also when the analysis of an index
-- needs the set before the query starts.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;
SET use_index_for_in_with_subqueries = 1, use_query_condition_cache = 0, log_queries = 1;

DROP TABLE IF EXISTS set_source;
DROP TABLE IF EXISTS set_with_key;
DROP TABLE IF EXISTS set_without_key;
CREATE TABLE set_source (a UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100;
CREATE TABLE set_with_key (a UInt32) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100;
CREATE TABLE set_without_key (a UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100;
INSERT INTO set_source SELECT number % 1000 FROM numbers(2000);
INSERT INTO set_with_key SELECT number FROM numbers(10000);
INSERT INTO set_without_key SELECT number FROM numbers(10000);

RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r2", "op": "read", "table": "set_source", "columns": ["a"], "mode": "parallel"},
  {"id": "e", "op": "exchange", "kind": "shuffle", "input": "r2", "keys": ["a"]},
  {"id": "ag", "op": "aggregate", "input": "e", "keys": ["a"], "aggregates": ["count() AS n"]},
  {"id": "f", "op": "filter", "input": "ag", "condition": "n = 2", "columns": ["a"]},
  {"id": "__plan_set_s", "op": "exchange", "kind": "gather", "input": "f"},
  {"id": "r", "op": "read", "table": "set_without_key", "columns": ["a"], "filter": "a IN (__plan_set_s)", "mode": "parallel", "sets": ["__plan_set_s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "r"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(a) AS s1"]}]}$plan$
SETTINGS log_comment = 'set_without_key';

RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r2", "op": "read", "table": "set_source", "columns": ["a"], "mode": "parallel"},
  {"id": "e", "op": "exchange", "kind": "shuffle", "input": "r2", "keys": ["a"]},
  {"id": "ag", "op": "aggregate", "input": "e", "keys": ["a"], "aggregates": ["count() AS n"]},
  {"id": "f", "op": "filter", "input": "ag", "condition": "n = 2", "columns": ["a"]},
  {"id": "__plan_set_s", "op": "exchange", "kind": "gather", "input": "f"},
  {"id": "r", "op": "read", "table": "set_with_key", "columns": ["a"], "filter": "a IN (__plan_set_s)", "mode": "parallel", "sets": ["__plan_set_s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "r"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(a) AS s1"]}]}$plan$
SETTINGS log_comment = 'set_with_key';

SYSTEM FLUSH LOGS query_log;

SELECT '-- the distributed plans that the query ran: the plan of the set and the plan of the result';
SELECT log_comment, ProfileEvents['DistributedPlanLocalExecution']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query LIKE 'RUN PLAN%'
ORDER BY event_time_microseconds;

DROP TABLE set_source;
DROP TABLE set_with_key;
DROP TABLE set_without_key;
