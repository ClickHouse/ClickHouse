-- An `array_join` node of a plan document is `ARRAY JOIN columns`: it returns one row for each element of the
-- arrays of the columns. A column keeps its name and has the elements in the place of the arrays.

DROP TABLE IF EXISTS t_doc_articles;
DROP TABLE IF EXISTS t_doc_picked;

CREATE TABLE t_doc_articles (a_id UInt64, a_tags Array(String), a_weights Array(UInt64)) ENGINE = MergeTree ORDER BY a_id;
CREATE TABLE t_doc_picked (p_id UInt64) ENGINE = MergeTree ORDER BY p_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_articles;
SYSTEM STOP MERGES t_doc_picked;
-- The articles 0 and 4 have no tags.
INSERT INTO t_doc_articles
SELECT number, arrayMap(x -> 't' || toString(x), range(number % 4)), arrayMap(x -> x * 10 + number, range(number % 4))
FROM numbers(8);
INSERT INTO t_doc_picked VALUES (1), (2), (5);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- one row for each tag, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"], "filter": "a_id < 4"},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["a_id ASC", "a_tags ASC"]}]}$plan$;
SELECT a_id, a_tags FROM t_doc_articles ARRAY JOIN a_tags WHERE a_id < 4 ORDER BY a_id, a_tags;

SELECT '-- two columns: the elements with the same position are in one row, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags", "a_weights"], "filter": "a_id < 4"},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags", "a_weights"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["a_id ASC", "a_tags ASC"]}]}$plan$;
SELECT a_id, a_tags, a_weights FROM t_doc_articles ARRAY JOIN a_tags, a_weights WHERE a_id < 4 ORDER BY a_id, a_tags;

SELECT '-- a column that is not in the list keeps its arrays';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags", "a_weights"], "filter": "a_id = 2"},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["a_tags ASC"]}]}$plan$;

SELECT '-- with `left` a row with empty arrays stays, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"], "filter": "a_id < 2"},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags"], "left": true},
  {"id": "s", "op": "sort", "input": "a", "by": ["a_id ASC", "a_tags ASC"]}]}$plan$;
SELECT a_id, a_tags FROM t_doc_articles LEFT ARRAY JOIN a_tags WHERE a_id < 2 ORDER BY a_id, a_tags;

SELECT '-- the elements as the input of an aggregation, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_tags", "a_weights"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags", "a_weights"]},
  {"id": "g", "op": "aggregate", "input": "a", "keys": ["a_tags"], "aggregates": ["count() AS articles", "sum(a_weights) AS weight"]},
  {"id": "s", "op": "sort", "input": "g", "by": ["a_tags ASC"]}]}$plan$;
SELECT tag, count(), sum(weight) FROM t_doc_articles ARRAY JOIN a_tags AS tag, a_weights AS weight GROUP BY tag ORDER BY tag;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the plan has one `ArrayJoin` step above the read';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags"]}]}$plan$;

SELECT '-- the document of a query with `ARRAY JOIN` and a condition on the elements';
EXPLAIN plan_document = 1 SELECT a_id, tag FROM t_doc_articles ARRAY JOIN a_tags AS tag WHERE tag != 't0'
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    optimize_move_to_prewhere = 1;

SELECT '-- the document of a query with `LEFT ARRAY JOIN` of two columns';
EXPLAIN plan_document = 1 SELECT a_id, tag, weight FROM t_doc_articles LEFT ARRAY JOIN a_tags AS tag, a_weights AS weight
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the document of a query with the function `arrayJoin`';
EXPLAIN plan_document = 1 SELECT a_id, arrayJoin(a_tags) AS tag FROM t_doc_articles
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- arrays with different sizes in one row have no form in a document';
EXPLAIN plan_document = 1 SELECT a_id, tag, weight FROM t_doc_articles ARRAY JOIN a_tags AS tag, [1, 2] AS weight
SETTINGS enable_unaligned_array_join = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a column that the input does not have';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_weights"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a column that has no arrays';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_id"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the node needs the columns';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": []}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a join above the node, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_id", "a_tags"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["a_tags"]},
  {"id": "p", "op": "read", "table": "t_doc_picked", "columns": ["p_id"]},
  {"id": "j", "op": "join", "inputs": ["a", "p"], "on": "a_id = p_id"},
  {"id": "s", "op": "sort", "input": "j", "by": ["a_id ASC", "a_tags ASC"]}]}$plan$;
SELECT a_id, tag, p_id FROM (SELECT a_id, tag FROM t_doc_articles ARRAY JOIN a_tags AS tag) AS a JOIN t_doc_picked ON a_id = p_id
ORDER BY a_id, tag;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- one node of a cluster gets the rows of all nodes and makes the rows of the elements';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_tags", "a_weights"], "mode": "parallel"},
  {"id": "e", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "array_join", "input": "e", "columns": ["a_tags", "a_weights"]},
  {"id": "g", "op": "aggregate", "input": "a", "keys": ["a_tags"], "aggregates": ["count() AS articles", "sum(a_weights) AS weight"]},
  {"id": "s", "op": "sort", "input": "g", "by": ["a_tags ASC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_articles", "columns": ["a_tags", "a_weights"], "mode": "parallel"},
  {"id": "e", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "array_join", "input": "e", "columns": ["a_tags", "a_weights"]},
  {"id": "g", "op": "aggregate", "input": "a", "keys": ["a_tags"], "aggregates": ["count() AS articles", "sum(a_weights) AS weight"]},
  {"id": "s", "op": "sort", "input": "g", "by": ["a_tags ASC"]}]}$plan$;

DROP TABLE t_doc_articles;
DROP TABLE t_doc_picked;

-- ------------------------------------------------------------

-- The query uses no element of the arrays, so the plan reads their sizes only, and the document makes arrays of these sizes.

SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS array_sizes;
CREATE TABLE array_sizes (id UInt64, a Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO array_sizes SELECT number, range(number % 5) FROM numbers(100);

SELECT count(), sum(id) FROM array_sizes ARRAY JOIN a;
EXPLAIN plan_document = 1 SELECT count(), sum(id) FROM array_sizes ARRAY JOIN a;

SELECT count(), sum(id) FROM array_sizes LEFT ARRAY JOIN a;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "array_sizes", "columns": ["id", "a.size0"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["id", "arrayWithConstant(`a.size0`, 0) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(id) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "array_sizes", "columns": ["id", "a.size0"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["id", "arrayWithConstant(`a.size0`, 0) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"]},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(id) AS s"]}]}$plan$;

DROP TABLE array_sizes;

-- ------------------------------------------------------------

-- The elements of `[]` have the type `Nothing`. A query cannot return such a column, and a node of a plan document is
-- planned as a query, so the export refuses the plan. An empty array with a type has a document.

EXPLAIN plan_document = 1 SELECT dummy FROM system.one LEFT ARRAY JOIN [] AS a; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT dummy FROM system.one ARRAY JOIN [] AS a; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT dummy FROM system.one LEFT ARRAY JOIN [] AS a, [1] AS b; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT count(arrayJoin([])) FROM system.one; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS t_empty_array;
CREATE TABLE t_empty_array (a UInt64) ENGINE = MergeTree ORDER BY a;
EXPLAIN plan_document = 1 SELECT a FROM t_empty_array ORDER BY [][a]; -- { serverError NOT_IMPLEMENTED }
DROP TABLE t_empty_array;

SELECT '-- an empty array with a type';
EXPLAIN plan_document = 1 SELECT dummy, a FROM system.one LEFT ARRAY JOIN []::Array(UInt8) AS a;
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["dummy", "[]::Array(UInt8) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true}]}$plan$;

SELECT '-- the elements of an empty map are tuples, which a node can return';
EXPLAIN plan_document = 1 SELECT count() FROM system.one LEFT ARRAY JOIN map() AS a;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["map() AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- NULL and an empty array as values';
EXPLAIN plan_document = 1 SELECT NULL AS x, [] AS y FROM system.one;
