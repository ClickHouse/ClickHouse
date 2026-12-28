-- The server adds runtime filters to the joins of a plan document, as it does for the joins of a query. A filter goes
-- below the exchanges only where a row that it drops cannot change the result.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id
SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi';
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id
SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi';
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 97, number * 7 % 1000 FROM numbers(2000);
INSERT INTO t_doc_customers SELECT number, ['EU', 'US', 'ASIA'][number % 3 + 1] FROM numbers(80);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;
-- Without `PREWHERE` a runtime filter stays in a step above the read, where the printed plan shows it.
SET optimize_move_to_prewhere = 0;
SET enable_join_runtime_filters = 1, distributed_plan_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;

SELECT '-- shuffle join: the filter goes below the shuffle';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xo", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SET log_comment = '06330_shuffle';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xo", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SET log_comment = '';
SELECT count(), sum(o_total) FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- broadcast join: the server that runs the task adds the filter';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SET log_comment = '06330_broadcast';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SET log_comment = '';
SELECT count(), sum(o_total) FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- the filters drop rows before they come to the join';
-- The tasks of the plan have their own rows in the log.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, sum(ProfileEvents['RuntimeFilterRowsChecked']) > 0, sum(ProfileEvents['RuntimeFilterRowsPassed']) < sum(ProfileEvents['RuntimeFilterRowsChecked'])
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06330_shuffle', '06330_broadcast')
GROUP BY log_comment ORDER BY log_comment;

SELECT '-- two joins: both filters go to the first read';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "d0", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_id < 30"},
  {"id": "d", "op": "project", "input": "d0", "columns": ["c_id AS d_id"]},
  {"id": "xo", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "xj", "op": "exchange", "input": "j", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "xd", "op": "exchange", "input": "d", "kind": "shuffle", "keys": ["d_id"]},
  {"id": "k", "op": "join", "inputs": ["xj", "xd"], "on": "o_id = d_id"},
  {"id": "g", "op": "exchange", "input": "k", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "d0", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_id < 30"},
  {"id": "d", "op": "project", "input": "d0", "columns": ["c_id AS d_id"]},
  {"id": "xo", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "xj", "op": "exchange", "input": "j", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "xd", "op": "exchange", "input": "d", "kind": "shuffle", "keys": ["d_id"]},
  {"id": "k", "op": "join", "inputs": ["xj", "xd"], "on": "o_id = d_id"},
  {"id": "g", "op": "exchange", "input": "k", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders JOIN t_doc_customers AS c ON o_cust = c.c_id JOIN t_doc_customers AS d ON o_id = d.c_id
WHERE c.c_region = 'EU' AND d.c_id < 30;

-- In the plans below, a filter at the read would change the result.

SELECT '-- a limit below the join';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "sort", "phase": "partial", "input": "o", "by": ["o_id ASC"], "limit": 100},
  {"id": "gp", "op": "exchange", "input": "p", "kind": "gather"},
  {"id": "f", "op": "sort", "phase": "final", "input": "gp"},
  {"id": "xl", "op": "exchange", "input": "f", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT * FROM t_doc_orders ORDER BY o_id LIMIT 100) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- a left join returns the rows without a match';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xl", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "kind": "left", "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders LEFT JOIN (SELECT * FROM t_doc_customers WHERE c_region = 'EU') ON o_cust = c_id;

SELECT '-- the key of the join is an aggregate';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xa", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "a", "op": "aggregate", "input": "xa", "keys": ["o_cust"], "aggregates": ["min(o_total) AS m"]},
  {"id": "pa", "op": "project", "input": "a", "columns": ["o_cust AS o_total", "m"]},
  {"id": "xl", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["m"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "m = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust AS o_total, min(t.o_total) AS m FROM t_doc_orders AS t GROUP BY o_cust) JOIN t_doc_customers ON m = c_id WHERE c_region = 'EU';

SELECT '-- a window function with another partition';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xw", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_total"]},
  {"id": "s", "op": "sort", "input": "xw", "by": ["o_total ASC", "o_id ASC"], "partition_by": ["o_total"]},
  {"id": "w", "op": "window", "input": "s", "partition_by": ["o_total"], "order_by": ["o_id ASC"], "functions": ["sum(o_id) AS w_sum"]},
  {"id": "pw", "op": "project", "input": "w", "columns": ["o_cust", "w_sum AS o_total"]},
  {"id": "xl", "op": "exchange", "input": "pw", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, sum(o_id) OVER (PARTITION BY t.o_total ORDER BY o_id) AS o_total FROM t_doc_orders AS t) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- a function that counts the rows of its block';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "go", "by": ["o_id ASC"]},
  {"id": "pn", "op": "project", "input": "s", "columns": ["o_cust", "rowNumberInAllBlocks() AS o_total"]},
  {"id": "xl", "op": "exchange", "input": "pn", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, o_id AS o_total FROM t_doc_orders) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- a rollup';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "go", "keys": ["o_cust"], "grouping": "rollup", "aggregates": ["sum(o_total) AS o_total"]},
  {"id": "xl", "op": "exchange", "input": "a", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, sum(t.o_total) AS o_total FROM t_doc_orders AS t GROUP BY o_cust WITH ROLLUP) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU' SETTINGS group_by_use_nulls = 0;

SELECT '-- a filter with rows that `fill` adds';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel", "filter": "o_id < 97 AND o_id % 5 = 0"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "go", "by": ["o_cust ASC"]},
  {"id": "fi", "op": "fill", "input": "s", "by": ["o_cust ASC WITH FILL"]},
  {"id": "xl", "op": "exchange", "input": "fi", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, o_total FROM t_doc_orders WHERE o_id < 97 AND o_id % 5 = 0 ORDER BY o_cust WITH FILL) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- a cube';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "go", "keys": ["o_cust"], "grouping": "cube", "aggregates": ["sum(o_total) AS o_total"]},
  {"id": "xl", "op": "exchange", "input": "a", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, sum(t.o_total) AS o_total FROM t_doc_orders AS t GROUP BY o_cust WITH CUBE) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU' SETTINGS group_by_use_nulls = 0;

SELECT '-- grouping sets';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "go", "keys": ["o_cust"], "grouping_sets": [["o_cust"], []], "aggregates": ["sum(o_total) AS o_total"]},
  {"id": "xl", "op": "exchange", "input": "a", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, sum(t.o_total) AS o_total FROM t_doc_orders AS t GROUP BY GROUPING SETS ((o_cust), ())) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU' SETTINGS group_by_use_nulls = 0;

SELECT '-- a limit for each value of another column';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "go", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "go", "by": ["o_id ASC"]},
  {"id": "lb", "op": "limit_by", "input": "s", "by": ["o_total"], "limit": 1},
  {"id": "xl", "op": "exchange", "input": "lb", "kind": "scatter", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT * FROM t_doc_orders ORDER BY o_id LIMIT 1 BY o_total) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- the key of the join is an element of an array';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "pr", "op": "project", "input": "o", "columns": ["[o_cust, o_cust + 1] AS o_cust", "o_total"]},
  {"id": "aj", "op": "array_join", "input": "pr", "columns": ["o_cust"]},
  {"id": "xl", "op": "exchange", "input": "aj", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT arrayJoin([t.o_cust, t.o_cust + 1]) AS o_cust, o_total FROM t_doc_orders AS t) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

SELECT '-- an `asof` join: without a row that the filter drops it would take another row';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "nums", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel"},
  {"id": "pn", "op": "project", "input": "nums", "columns": ["c_id AS n_key", "toUInt64(1500) AS n_time"]},
  {"id": "xn", "op": "exchange", "input": "pn", "kind": "shuffle", "keys": ["n_key"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "po", "op": "project", "input": "o", "columns": ["o_total % 80 AS a_key", "o_id", "o_cust", "o_total"]},
  {"id": "xo", "op": "exchange", "input": "po", "kind": "shuffle", "keys": ["a_key"]},
  {"id": "as", "op": "join", "inputs": ["xn", "xo"], "strictness": "asof", "on": "n_key = a_key AND n_time >= o_id"},
  {"id": "xl", "op": "exchange", "input": "as", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel", "filter": "c_region = 'EU'"},
  {"id": "xc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s"]}]}$plan$;
SELECT count(), sum(o_total) FROM (SELECT o_cust, o_total FROM (SELECT c_id AS n_key, toUInt64(1500) AS n_time FROM t_doc_customers) ASOF JOIN (SELECT o_total % 80 AS a_key, o_id, o_cust, o_total FROM t_doc_orders) ON n_key = a_key AND n_time >= o_id) JOIN t_doc_customers ON o_cust = c_id WHERE c_region = 'EU';

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
