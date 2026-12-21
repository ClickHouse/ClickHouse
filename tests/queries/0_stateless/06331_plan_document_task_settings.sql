-- A server that runs a part of a distributed plan must not see whether the plan is from SQL or from a plan document.
-- The settings that keep a document as written are only for the planning on the server that gets the document, so a
-- task runs its part of the plan with the settings of the client.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server, each as a task.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;
-- With these settings a task makes a runtime filter for a join of its part of a plan.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash';

-- The join and the read of its left input are in one stage. A step that makes a filter and has no filter exchange
-- does nothing in a task, for a plan from SQL and for a plan from a document. The task makes the filter of its join.
SET log_comment = '06331_task_of_plan_document';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500", "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SET log_comment = '';

SYSTEM FLUSH LOGS query_log;

SELECT '-- tasks ran; tasks that got a planning setting of the document; a task made a filter; the filter dropped rows';
SELECT
    count() > 0,
    countIf(mapContains(Settings, 'query_plan_filter_push_down')),
    sum(ProfileEvents['RuntimeFiltersCreated']) > 0,
    sum(ProfileEvents['RuntimeFilterRowsPassed']) < sum(ProfileEvents['RuntimeFilterRowsChecked'])
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND NOT is_initial_query AND log_comment = '06331_task_of_plan_document';

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
