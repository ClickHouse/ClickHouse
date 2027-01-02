-- More than one node of a plan document can name one set. The rows of the set are then made one time. The server
-- makes such a plan for a query when it copies a condition with an `IN` to the other input of a join.

DROP TABLE IF EXISTS t_set_orders;
DROP TABLE IF EXISTS t_set_lines;

CREATE TABLE t_set_orders (o_id UInt64, o_group UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_set_lines (l_order UInt64, l_group UInt64, l_qty UInt64) ENGINE = MergeTree ORDER BY l_order;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_set_orders;
SYSTEM STOP MERGES t_set_lines;
INSERT INTO t_set_orders SELECT number, number % 50, number * 10 FROM numbers(1000);
INSERT INTO t_set_lines SELECT number % 1000, number % 50, number % 7 FROM numbers(5000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- two reads name one set, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_order"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 17"},
  {"id": "__plan_set_keys", "op": "project", "input": "big", "columns": ["l_order AS big_order"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_id IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_order IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "j", "op": "join", "inputs": ["o", "l"], "on": "o_id = l_order"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS lines", "sum(o_total) AS total", "sum(l_qty) AS qty"]}]}$plan$;
SELECT count(), sum(o_total), sum(l_qty) FROM t_set_orders INNER JOIN t_set_lines ON o_id = l_order
WHERE o_id IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17);

SELECT '-- a read and a filter name one set, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_order"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 17"},
  {"id": "__plan_set_keys", "op": "project", "input": "big", "columns": ["l_order AS big_order"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_id IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"]},
  {"id": "j", "op": "join", "inputs": ["o", "l"], "kind": "right", "on": "o_id = l_order"},
  {"id": "f", "op": "filter", "input": "j", "condition": "l_order NOT IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "a", "op": "aggregate", "input": "f", "aggregates": ["count() AS lines", "sum(o_total) AS total", "sum(l_qty) AS qty"]}]}$plan$;
SELECT count(), sum(o_total), sum(l_qty)
FROM (SELECT * FROM t_set_orders WHERE o_id IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17)) AS o
RIGHT JOIN t_set_lines ON o_id = l_order
WHERE l_order NOT IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17);

SELECT '-- the shared set is the second set of the read and the first set of the filter, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_groups", "op": "read", "table": "t_set_orders", "columns": ["o_group"], "filter": "o_id < 3"},
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_order"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 17"},
  {"id": "__plan_set_keys", "op": "project", "input": "big", "columns": ["l_order AS big_order"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"],
   "filter": "l_group IN __plan_set_groups OR l_order IN __plan_set_keys", "sets": ["__plan_set_groups", "__plan_set_keys"]},
  {"id": "f", "op": "filter", "input": "l", "condition": "l_order NOT IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "a", "op": "aggregate", "input": "f", "aggregates": ["count() AS lines", "sum(l_qty) AS qty"]}]}$plan$;
SELECT count(), sum(l_qty)
FROM
(
    SELECT * FROM t_set_lines
    WHERE l_group IN (SELECT o_group FROM t_set_orders WHERE o_id < 3)
        OR l_order IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17)
)
WHERE l_order NOT IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17);

SELECT '-- the rows of the set are made one time: its plan reads the 5000 lines, and each read reads its table one time';
-- The set has all groups, so no index can drop a row of a table.
SET log_comment = '06418_shared_set_made_one_time';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_group", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_group"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "__plan_set_groups", "op": "project", "input": "sums", "columns": ["l_group AS set_group"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "j", "op": "join", "inputs": ["o", "l"], "on": "o_id = l_order"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS lines", "sum(o_total) AS total", "sum(l_qty) AS qty"]}]}$plan$;
SET log_comment = '';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06418_shared_set_made_one_time' AND query LIKE 'RUN PLAN%';

-- With a condition in `PREWHERE`, the optimization of the plan fills the set, and the plan does not show how.
SET optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0, enable_join_runtime_filters = 1;

SELECT '-- the plan has the plan of the set one time';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_group", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_group"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 300"},
  {"id": "__plan_set_groups", "op": "project", "input": "big", "columns": ["l_group AS set_group"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "j", "op": "join", "inputs": ["o", "l"], "on": "o_id = l_order"}]}$plan$;

SELECT '-- the document of that plan';
-- The filter of the set keeps its column `qty`, which no node uses, without this setting, and the document shows it.
SET query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_group", "l_qty"]},
  {"id": "sums", "op": "aggregate", "input": "all_lines", "keys": ["l_group"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 300"},
  {"id": "__plan_set_groups", "op": "project", "input": "big", "columns": ["l_group AS set_group"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "j", "op": "join", "inputs": ["o", "l"], "on": "o_id = l_order"}]}$plan$;

SELECT '-- the document of a query: the server copies the condition with the `IN` to the read of the lines';
EXPLAIN plan_document = 1
SELECT o_total, l_qty FROM t_set_orders INNER JOIN t_set_lines ON o_id = l_order
WHERE o_id IN (SELECT l_order FROM t_set_lines GROUP BY l_order HAVING sum(l_qty) > 17)
SETTINGS enable_join_runtime_filters = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, query_plan_merge_filters = 1, query_plan_filter_push_down = 1,
    query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the nodes that name a set must be in one plan';
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_set_groups", "op": "read", "table": "t_set_lines", "columns": ["l_group"], "filter": "l_qty > 5"},
  {"id": "__plan_set_ids", "op": "read", "table": "t_set_lines", "columns": ["l_order"], "filter": "l_group IN __plan_set_groups", "sets": ["__plan_set_groups"]},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id"], "filter": "o_group IN __plan_set_groups AND o_id IN __plan_set_ids",
   "sets": ["__plan_set_groups", "__plan_set_ids"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a plan for a cluster: the reads of two stages name one set';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "mode": "parallel"},
  {"id": "sl", "op": "exchange", "input": "all_lines", "kind": "shuffle", "keys": ["l_order"]},
  {"id": "sums", "op": "aggregate", "input": "sl", "keys": ["l_order"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 17"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["l_order AS big_order"]},
  {"id": "__plan_set_gk", "op": "exchange", "input": "keys", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_id IN __plan_set_gk", "sets": ["__plan_set_gk"],
   "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_order IN __plan_set_gk", "sets": ["__plan_set_gk"],
   "mode": "parallel"},
  {"id": "sj", "op": "exchange", "input": "l", "kind": "shuffle", "keys": ["l_order"]},
  {"id": "j", "op": "join", "inputs": ["so", "sj"], "on": "o_id = l_order"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS lines", "sum(o_total) AS total", "sum(l_qty) AS qty"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "all_lines", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "mode": "parallel"},
  {"id": "sl", "op": "exchange", "input": "all_lines", "kind": "shuffle", "keys": ["l_order"]},
  {"id": "sums", "op": "aggregate", "input": "sl", "keys": ["l_order"], "aggregates": ["sum(l_qty) AS qty"]},
  {"id": "big", "op": "filter", "input": "sums", "condition": "qty > 17"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["l_order AS big_order"]},
  {"id": "__plan_set_gk", "op": "exchange", "input": "keys", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_set_orders", "columns": ["o_id", "o_total"], "filter": "o_id IN __plan_set_gk", "sets": ["__plan_set_gk"],
   "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "l", "op": "read", "table": "t_set_lines", "columns": ["l_order", "l_qty"], "filter": "l_order IN __plan_set_gk", "sets": ["__plan_set_gk"],
   "mode": "parallel"},
  {"id": "sj", "op": "exchange", "input": "l", "kind": "shuffle", "keys": ["l_order"]},
  {"id": "j", "op": "join", "inputs": ["so", "sj"], "on": "o_id = l_order"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$;

DROP TABLE t_set_orders;
DROP TABLE t_set_lines;

-- ------------------------------------------------------------

-- The plan of a set of an `IN` runs with the exchanges that the document gives it, also when the analysis of an index
-- needs the set before the query starts.

SET optimize_move_to_prewhere = DEFAULT, query_plan_optimize_prewhere = DEFAULT;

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
    AND log_comment IN ('set_without_key', 'set_with_key')
ORDER BY event_time_microseconds;

DROP TABLE set_source;
DROP TABLE set_with_key;
DROP TABLE set_without_key;
