-- The server runs `INTERSECT DISTINCT` and `EXCEPT DISTINCT` as a join that ignores the limits of joins, takes `Dynamic`
-- keys, and leaves the limits of `DISTINCT` to the step above it. In a plan document the field `set_operation` of the
-- `join` node says this. The document keeps the `distinct` node.

DROP TABLE IF EXISTS set_left;
DROP TABLE IF EXISTS set_right;
DROP TABLE IF EXISTS set_left_dynamic;
DROP TABLE IF EXISTS set_right_dynamic;

CREATE TABLE set_left (x UInt64, y String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE set_right (x UInt64, y String) ENGINE = MergeTree ORDER BY x;
INSERT INTO set_left SELECT number % 6, 'a' FROM numbers(12);
INSERT INTO set_right SELECT number + 3, 'a' FROM numbers(5);
CREATE TABLE set_left_dynamic (x Dynamic) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE set_right_dynamic (x Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO set_left_dynamic VALUES (1), ('a'), (1), (NULL);
INSERT INTO set_right_dynamic VALUES (1), (NULL), ('b');

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET rewrite_intersect_except_distinct_to_join = 1, enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the documents of the two operations';
EXPLAIN plan_document = 1 SELECT x, y FROM set_left INTERSECT DISTINCT SELECT x, y FROM set_right;
EXPLAIN plan_document = 1 SELECT x, y FROM set_left EXCEPT DISTINCT SELECT x, y FROM set_right;

SELECT '-- the limits for the size of a join do not apply, as in the query';
SET max_rows_in_join = 1, join_overflow_mode = 'throw';
SELECT * FROM (SELECT x, y FROM set_left INTERSECT DISTINCT SELECT x, y FROM set_right) ORDER BY x;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "s", "op": "sort", "input": "d", "by": ["lx ASC"]}]}$plan$;
SELECT * FROM (SELECT x, y FROM set_left EXCEPT DISTINCT SELECT x, y FROM set_right) ORDER BY x;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "kind": "left", "strictness": "anti", "set_operation": "except",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "s", "op": "sort", "input": "d", "by": ["lx ASC"]}]}$plan$;
SET max_rows_in_join = 0;

SELECT '-- the limits of `DISTINCT` apply, as in the query';
SET max_rows_in_distinct = 1, distinct_overflow_mode = 'throw';
SELECT x, y FROM set_left INTERSECT DISTINCT SELECT x, y FROM set_right FORMAT Null; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$ FORMAT Null; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT x, y FROM set_left EXCEPT DISTINCT SELECT x, y FROM set_right FORMAT Null; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "kind": "left", "strictness": "anti", "set_operation": "except",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$ FORMAT Null; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SET max_rows_in_distinct = 0;

SELECT '-- a join that returns each row one time needs no set of rows for `DISTINCT`, so the limit in bytes does not apply';
SET max_bytes_in_distinct = 1;
SELECT count() FROM (SELECT x, y FROM set_left INTERSECT DISTINCT SELECT x, y FROM set_right);
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "c", "op": "aggregate", "input": "d", "aggregates": ["count() AS c"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "a", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "kind": "right", "strictness": "anti", "set_operation": "except",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["rx", "ry"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "c", "op": "aggregate", "input": "d", "aggregates": ["count() AS c"]}]}$plan$;
SET max_bytes_in_distinct = 0;

SELECT '-- the columns can be `Dynamic`';
SELECT toString(x) AS text FROM (SELECT x FROM set_left_dynamic INTERSECT DISTINCT SELECT x FROM set_right_dynamic) ORDER BY text;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "set_left_dynamic", "columns": ["x"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx"]},
  {"id": "b", "op": "read", "table": "set_right_dynamic", "columns": ["x"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx", "columns": ["lx"]},
  {"id": "d", "op": "distinct", "input": "j"},
  {"id": "t", "op": "project", "input": "d", "columns": ["toString(lx) AS text"]},
  {"id": "s", "op": "sort", "input": "t", "by": ["text ASC"]}]}$plan$;

SELECT '-- a `project` node between the join and the `distinct` node can make equal rows, so `DISTINCT` removes them';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "p", "op": "project", "input": "j", "columns": ["lx % 2 AS odd", "ly"]},
  {"id": "d", "op": "distinct", "input": "p"},
  {"id": "s", "op": "sort", "input": "d", "by": ["odd ASC"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "p", "op": "project", "input": "j", "columns": ["ly"]},
  {"id": "d", "op": "distinct", "input": "p"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "p", "op": "project", "input": "j", "columns": ["lx", "ly", "arrayJoin([1, 1]) AS one"]},
  {"id": "d", "op": "distinct", "input": "p"},
  {"id": "c", "op": "aggregate", "input": "d", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- joins that are not correct';
-- An unknown set operation.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "union",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The strictness is not the one of the set operation.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "kind": "left", "strictness": "any", "set_operation": "except",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Another algorithm.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect", "algorithm": "full_sorting_merge",
   "on": "lx <=> rx AND ly <=> ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The condition does not compare all columns.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The condition compares one column two times.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx <=> rx AND lx <=> toUInt64(ry)", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- `=` does not find a match for `NULL`.
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "a", "op": "read", "table": "set_left", "columns": ["x", "y"]},
  {"id": "l", "op": "project", "input": "a", "columns": ["x AS lx", "y AS ly"]},
  {"id": "b", "op": "read", "table": "set_right", "columns": ["x", "y"]},
  {"id": "r", "op": "project", "input": "b", "columns": ["x AS rx", "y AS ry"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "set_operation": "intersect",
   "on": "lx = rx AND ly = ry", "columns": ["lx", "ly"]},
  {"id": "d", "op": "distinct", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE set_left;
DROP TABLE set_right;
DROP TABLE set_left_dynamic;
DROP TABLE set_right_dynamic;
