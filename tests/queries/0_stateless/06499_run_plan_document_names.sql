-- What a name means in a plan document: in a policy or a view, in an id of a set or of a scalar, and in a lambda.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS names_policy;
DROP VIEW IF EXISTS names_view;
DROP TABLE IF EXISTS names_rows;
CREATE TABLE names_policy (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO names_policy VALUES (1, 0);
CREATE ROW POLICY names_policy_06499 ON names_policy USING (x + 1 AS y) > 0 AND y < 2 TO ALL;
CREATE TABLE names_rows (x UInt64, `a column with space` UInt64, `column.with.dot` UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO names_rows VALUES (1, 10, 100);
CREATE VIEW names_view AS SELECT x + 1 AS x, x AS y FROM names_rows;

SELECT '-- a row policy and a view with an alias that is also a column: SQL, document';
SELECT count() FROM names_policy;
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "names_policy", "columns": ["x", "y"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows"]}]}$plan$;
SELECT x, y FROM names_view;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_view", "columns": ["x", "y"]}]}$plan$;

SELECT '-- in the filter of a read, an alias that is not a column of the table';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x", "y"], "filter": "(x + 1 AS y) > 0 AND y < 5"}]}$plan$;
SELECT '-- an alias with the name of a column of the table is refused, also of a column that the node does not read';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_policy", "columns": ["x"], "filter": "(x + 1 AS y) > 0"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "(rand() AS x) % 2 = 0"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- column names with spaces and dots';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["a column with space", "column.with.dot"], "filter": "`a column with space` > 5"},
  {"id": "p", "op": "project", "input": "r", "columns": ["`a column with space` + `column.with.dot` AS total"]}]}$plan$;

SELECT '-- the id of a scalar or of a set must have its prefix and no dot: `s.x` could also be the element `x` of `s`';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "s.x", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["s.x"],
   "columns": ["arrayMap(s -> s.x, [CAST(tuple(1), 'Tuple(x UInt8)')]) AS a", "s.x AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_scalar_s.x", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_s.x"], "columns": ["__plan_scalar_s.x AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "s", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "sets": ["s"], "condition": "x IN (s)"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_set_", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "sets": ["__plan_set_"], "condition": "x IN (__plan_set_)"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_set_1", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"], "sets": ["__plan_set_1"],
   "columns": ["arrayMap(s -> s.x, [CAST(tuple(1), 'Tuple(x UInt8)')]) AS a", "x IN (__plan_set_1) AS b", "__plan_scalar_v AS c"]}]}$plan$;

SELECT '-- a lambda with more than one argument';
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 SELECT arrayMap((a, b) -> arraySum((c, d) -> c * d + a, [b], [b]), [x], [x + 1]) AS result FROM names_rows;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r",
   "columns": ["arrayMap((a, b) -> arraySum((c, d) -> ((c * d) + a), array(b), array(b)), array(x), array(x + 1)) AS result"]}]}$plan$;
SELECT arrayMap((a, b) -> arraySum((c, d) -> c * d + a, [b], [b]), [x], [x + 1]) AS result FROM names_rows;

DROP ROW POLICY names_policy_06499 ON names_policy;
DROP TABLE names_policy;
DROP VIEW names_view;
DROP TABLE names_rows;
