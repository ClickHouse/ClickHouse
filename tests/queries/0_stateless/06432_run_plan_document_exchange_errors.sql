-- Plan documents that would return wrong rows because of the places of their exchanges. The server refuses them.
-- All parts of the plans run on this server. Small granules: the parallel reads must split the rows between the tasks.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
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

-- One input of the join is not split
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }

-- The inputs of the join are split by other columns
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_id"]},
  {"id": "xc", "op": "exchange", "kind": "shuffle", "input": "c", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["xo", "xc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }

-- Copies of the right input of a right join
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"]},
  {"id": "xc", "op": "exchange", "kind": "broadcast", "input": "c"},
  {"id": "j", "op": "join", "inputs": ["o", "xc"], "on": "o_cust = c_id", "kind": "right"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }

-- Copies of the left input of a left join
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"]},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "broadcast", "input": "o"},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "on": "o_cust = c_id", "kind": "left"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c", "sum(o_total) AS s", "sum(c_id) AS k"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }

-- A node that is not an exchange is between the two phases
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "xp", "op": "exchange", "kind": "shuffle", "input": "p", "keys": ["o_cust"]},
  {"id": "f", "op": "aggregate", "phase": "final", "input": "p2"},
  {"id": "p2", "op": "filter", "input": "xp", "condition": "1"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"}]}'; -- { serverError BAD_ARGUMENTS }

-- An aggregation in tasks without a shuffle
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "f", "op": "aggregate", "phase": "single", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"}]}'; -- { serverError BAD_ARGUMENTS }

-- An aggregation without keys in tasks
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "f", "op": "aggregate", "input": "o", "aggregates": ["count() AS c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"}]}'; -- { serverError BAD_ARGUMENTS }

-- The rows are split by a column that is not a key
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_id"]},
  {"id": "f", "op": "aggregate", "phase": "single", "input": "xo", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "f"}]}'; -- { serverError BAD_ARGUMENTS }

-- A distinct in tasks without a shuffle
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_cust"], "mode": "parallel"},
  {"id": "d", "op": "distinct", "input": "o"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "d"}]}'; -- { serverError BAD_ARGUMENTS }

-- A limit in tasks
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "l", "op": "limit", "input": "o", "limit": 3},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "l"}]}'; -- { serverError BAD_ARGUMENTS }

-- A sort with a limit in tasks, and no limit above
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "o", "by": ["o_total"], "limit": 3},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["o_total"]}]}'; -- { serverError BAD_ARGUMENTS }

-- The limit above needs another order
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "o", "by": ["o_total"], "limit": 3},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s"},
  {"id": "r", "op": "sort", "input": "g", "by": ["o_id"], "limit": 3}]}'; -- { serverError BAD_ARGUMENTS }

-- The window has no shuffle
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "o", "by": ["o_cust"], "partition_by": ["o_cust"]},
  {"id": "w", "op": "window", "input": "s", "partition_by": ["o_cust"], "functions": ["count() AS n"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "w"}]}'; -- { serverError BAD_ARGUMENTS }

-- The gather merges rows that are not sorted
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "o", "sorted_by": ["o_total"]}]}'; -- { serverError BAD_ARGUMENTS }

-- A union of rows in tasks and rows in one task
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id"]},
  {"id": "u", "op": "union", "inputs": ["o", "c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "u"}]}'; -- { serverError BAD_ARGUMENTS }

-- A gather of copies
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"]},
  {"id": "b", "op": "exchange", "kind": "broadcast", "input": "c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "b"}]}'; -- { serverError BAD_ARGUMENTS }

-- The result is in more than one task
RUN PLAN '{"version": 1, "result": "xo", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_id"]}]}'; -- { serverError BAD_ARGUMENTS }

-- A function that depends on the rows of the task
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "q", "op": "project", "input": "o", "columns": ["rowNumberInAllBlocks() AS n"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "q"}]}'; -- { serverError BAD_ARGUMENTS }

-- A partial node without a final node
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "aggregate", "phase": "partial", "input": "o", "keys": ["o_cust"], "aggregates": ["count() AS c", "sum(o_total) AS s"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"}]}'; -- { serverError BAD_ARGUMENTS }


-- After a left join the column of the replicated input is not equal to the shuffle key in all rows
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust", "o_total"], "mode": "parallel"},
  {"id": "xo", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "customers", "columns": ["c_id", "c_region"], "mode": "replicated"},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "kind": "left", "on": "o_cust = c_id", "columns": ["c_id"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "d"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }
-- Copies of the left input of an `asof` join: each task would return its own row of the right input for a left row
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "o", "op": "read", "table": "orders", "columns": ["o_id", "o_cust"]},
  {"id": "xo", "op": "exchange", "kind": "broadcast", "input": "o"},
  {"id": "q", "op": "read", "table": "orders", "columns": ["o_id", "o_cust"], "mode": "parallel"},
  {"id": "c", "op": "project", "input": "q", "columns": ["o_id AS q_id", "o_cust AS q_cust"]},
  {"id": "j", "op": "join", "inputs": ["xo", "c"], "strictness": "asof", "on": "o_cust = q_cust AND o_id >= q_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }
-- The same for a `right any` join when it takes one row of the right input for each left row
SET any_join_distinct_right_table_keys = 1;
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "c", "op": "read", "table": "customers", "columns": ["c_id"]},
  {"id": "xc", "op": "exchange", "kind": "broadcast", "input": "c"},
  {"id": "o", "op": "read", "table": "orders", "columns": ["o_cust"], "mode": "parallel"},
  {"id": "j", "op": "join", "inputs": ["xc", "o"], "kind": "right", "strictness": "any", "on": "c_id = o_cust"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "aggregates": ["count() AS c"], "input": "g"}]}'; -- { serverError BAD_ARGUMENTS }

DROP TABLE orders;
DROP TABLE customers;
DROP TABLE empty_orders;
