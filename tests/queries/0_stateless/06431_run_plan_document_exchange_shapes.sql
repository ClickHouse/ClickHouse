-- Plan documents with exchanges, each followed by the query in SQL that gives the same rows.
-- All parts of the plans run on this server. Small granules: the parallel reads must split the rows between the tasks.

SET allow_experimental_query_plan_document = 1;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- These limits are for the rows of all tasks, so with them an aggregation or a distinct cannot run in several tasks.
SET max_rows_to_group_by = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;

DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS empty_orders;
CREATE TABLE orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi';
CREATE TABLE customers (c_id UInt64, c_region LowCardinality(String), c_id32 UInt32) ENGINE = MergeTree ORDER BY c_id SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi';
CREATE TABLE empty_orders AS orders;
INSERT INTO orders SELECT number, number % 97, number * 7 % 1000 FROM numbers(2000);
INSERT INTO customers SELECT number, ['EU', 'US', 'ASIA'][number % 3 + 1], number FROM numbers(80);

SELECT '-- Shuffle join';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "kind": "shuffle", "input": "c", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id) AS k FROM orders INNER JOIN customers ON o_cust = c_id;

SELECT '-- Shuffle join with keys of different types';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id32"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "kind": "shuffle", "input": "c", "keys": ["c_id32"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id32"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id32) AS k"]}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id32) AS k FROM orders JOIN customers ON o_cust = c_id32;

SELECT '-- Broadcast join';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"]},
  {"id": "xc", "op": "exchange", "kind": "broadcast", "input": "c"},
  {"id": "j", "op": "join", "inputs": ["o", "xc"], "on": "o_cust = c_id", "kind": "left"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id) AS k FROM orders LEFT JOIN customers ON o_cust = c_id;

SELECT '-- Join with a replicated read';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "replicated"},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id) AS k FROM orders INNER JOIN customers ON o_cust = c_id;

SELECT '-- Broadcast of the left input of a right join';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"]},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "broadcast", "input": "o"},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "on": "o_cust = c_id", "kind": "right"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id) AS k FROM orders RIGHT JOIN customers ON o_cust = c_id;

SELECT '-- Shuffle full join';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "xc", "op": "exchange", "kind": "shuffle", "input": "c", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id", "kind": "full"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s, sum(c_id) AS k FROM orders FULL JOIN customers ON o_cust = c_id;

SELECT '-- Two-phase aggregation with a shuffle of the states';
RUN PLAN '{"version": 1, "result": "ts", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "xp", "op": "exchange", "kind": "shuffle", "input": "p", "keys": ["o_cust"]},
  {"id": "f", "op": "aggregate", "phase": "final", "input": "xp"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"},
  {"id": "ts", "op": "sort", "input": "g", "by": ["s DESC", "o_cust"], "limit": 3}]}';
SELECT o_cust, count() AS c, sum(o_total) AS s FROM orders GROUP BY o_cust ORDER BY s DESC, o_cust LIMIT 3;

SELECT '-- Two-phase aggregation with a gather of the states';
RUN PLAN '{"version": 1, "result": "ts", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "xp", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "f", "op": "aggregate", "phase": "final", "input": "xp"},
  {"id": "ts", "op": "sort", "input": "f", "by": ["s DESC", "o_cust"], "limit": 3}]}';
SELECT o_cust, count() AS c, sum(o_total) AS s FROM orders GROUP BY o_cust ORDER BY s DESC, o_cust LIMIT 3;

SELECT '-- Aggregation in one phase after a shuffle of the rows';
RUN PLAN '{"version": 1, "result": "ts", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "f", "op": "aggregate", "phase": "single", "input": "xo", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"},
  {"id": "ts", "op": "sort", "input": "g", "by": ["s DESC", "o_cust"], "limit": 3}]}';
SELECT o_cust, count() AS c, sum(o_total) AS s FROM orders GROUP BY o_cust ORDER BY s DESC, o_cust LIMIT 3;

SELECT '-- Two-phase top-N';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "sort", "phase": "partial", "input": "o", "by": ["o_total DESC", "o_id"], "limit": 3},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p", "sorted_by": ["o_total DESC", "o_id"]},
  {"id": "r", "op": "sort", "phase": "final", "input": "g"}]}';
SELECT * FROM orders ORDER BY o_total DESC, o_id LIMIT 3;

SELECT '-- Window over partitions in tasks';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "s", "op": "sort", "input": "xo", "by": ["o_cust", "o_id"], "partition_by": ["o_cust"]},
  {"id": "w", "op": "window", "input": "s", "partition_by": ["o_cust"], "order_by": ["o_id"], "functions": ["sum(o_total) AS t"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "w"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(t) AS s"]}]}';
SELECT count() AS c, sum(t) AS s FROM (SELECT sum(o_total) OVER (PARTITION BY o_cust ORDER BY o_id) AS t FROM orders);

SELECT '-- Distinct in tasks';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_cust"], "mode": "parallel"},
  {"id": "d1", "op": "distinct", "phase": "partial", "input": "o"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "d1", "keys": ["o_cust"]},
  {"id": "d", "op": "distinct", "input": "xo"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "d"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_cust) AS s"]}]}';
SELECT count() AS c, sum(o_cust) AS s FROM (SELECT DISTINCT o_cust FROM orders);

SELECT '-- Union in tasks';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id"], "mode": "parallel"},
  {"id": "u", "op": "union", "inputs": ["o", "c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "u"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(o_id) AS s"]}]}';
SELECT count() AS c, sum(o_id) AS s FROM (SELECT o_id FROM orders UNION ALL SELECT c_id FROM customers);

SELECT '-- Parallel read of an empty table';
RUN PLAN '{"version": 1, "result": "ts", "nodes": [{"id": "o", "op": "read", "table": "empty_orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "xp", "op": "exchange", "kind": "shuffle", "input": "p", "keys": ["o_cust"]},
  {"id": "f", "op": "aggregate", "phase": "final", "input": "xp"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"},
  {"id": "ts", "op": "sort", "input": "g", "by": ["s DESC", "o_cust"], "limit": 3}]}';
SELECT o_cust, count() AS c, sum(o_total) AS s FROM empty_orders GROUP BY o_cust ORDER BY s DESC, o_cust LIMIT 3;

SELECT '-- A filter by the primary key, before the marks are split';
RUN PLAN '{"version": 1, "result": "ts", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel", "filter": "o_id < 100"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "xp", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "f", "op": "aggregate", "phase": "final", "input": "xp"},
  {"id": "ts", "op": "sort", "input": "f", "by": ["s DESC", "o_cust"], "limit": 3}]}';
SELECT o_cust, count() AS c, sum(o_total) AS s FROM orders WHERE o_id < 100 GROUP BY o_cust ORDER BY s DESC, o_cust LIMIT 3;

SELECT '-- Distinct by the column of a replicated input that the join makes equal to the shuffle key';
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "replicated"},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "on": "o_cust = c_id", "columns": ["c_id"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "d"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(c_id) AS s"], "input": "g"}]}';
SELECT count() AS c, sum(c_id) AS s FROM (SELECT DISTINCT c_id FROM orders INNER JOIN customers ON o_cust = c_id);

SELECT '-- Top-N in two phases where the gather does not name the order';
RUN PLAN '{"version": 1, "result": "f", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "s", "op": "sort", "phase": "partial", "input": "o", "by": ["o_total DESC", "o_id ASC"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s"},
  {"id": "f", "op": "sort", "phase": "final", "input": "g"}]}';
SELECT o_id, o_cust, o_total FROM orders ORDER BY o_total DESC, o_id ASC LIMIT 5;

SELECT '-- Rollup in two phases';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS t", "grouping(o_cust) AS l"], "grouping": "rollup"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "a", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "a", "by": ["l DESC", "t DESC", "o_cust ASC"], "limit": 3}]}';
SELECT o_cust, sum(o_total) AS t, grouping(o_cust) AS l FROM orders GROUP BY o_cust WITH ROLLUP ORDER BY l DESC, t DESC, o_cust LIMIT 3;

SELECT '-- A set whose plan has exchanges';
RUN PLAN '{"version": 1, "result": "r", "nodes": [
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id"], "filter": "c_region = \'EU\'", "mode": "parallel"},
  {"id": "__plan_set_gc", "op": "exchange", "kind": "gather", "input": "c"},
  {"id": "o", "op": "read", "table": "orders", "columns": ["o_total"], "filter": "o_cust IN __plan_set_gc", "sets": ["__plan_set_gc"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "o"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s"], "input": "g"}]}';
SELECT count() AS c, sum(o_total) AS s FROM orders WHERE o_cust IN (SELECT c_id FROM customers WHERE c_region = 'EU');

DROP TABLE orders;
DROP TABLE customers;
DROP TABLE empty_orders;

-- ------------------------------------------------------------

-- A plan document can have an aggregation in one phase above a shuffle of the input rows. The optimizer does not
-- choose such a plan when it does not know the number of the groups, but a document with it is a correct plan.

DROP TABLE IF EXISTS t_doc_orders;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
-- With a limit of the groups, the optimizer keeps every aggregation on one node.

-- Each equality of a column with itself divides the row estimate by the number of the column's values, so the
-- estimate is less than one row and the number of the groups is not known.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"],
   "filter": "o_cust = o_cust AND o_total = o_total", "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "a", "op": "aggregate", "input": "sh", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "f", "op": "filter", "input": "a", "condition": "o_cust < 3"},
  {"id": "g", "op": "exchange", "input": "f", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["o_cust ASC"]}]}$plan$;
SELECT o_cust, sum(o_total) FROM t_doc_orders WHERE o_cust < 3 GROUP BY o_cust ORDER BY o_cust;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"],
   "filter": "o_cust = o_cust AND o_total = o_total", "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "a", "op": "aggregate", "input": "sh", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"}]}$plan$;

DROP TABLE t_doc_orders;
