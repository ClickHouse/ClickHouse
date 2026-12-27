-- The expressions of a plan document follow `sql_compatible_division_for_integers` and the limits for the size of a query
-- as the text of a query does.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS big;
CREATE TABLE big (x UInt64, y UInt64 ALIAS x / 1) ENGINE = MergeTree ORDER BY x;
-- As `Float64` the two numbers are equal.
INSERT INTO big VALUES (9007199254740992), (9007199254740993);
CREATE VIEW big_view AS SELECT x / 1 AS q FROM big;

SET sql_compatible_division_for_integers = 1;

SELECT 'SQL';
SELECT x / 1 AS q, toTypeName(x / 1) AS t FROM big ORDER BY q;

SELECT 'A projection, a filter, a set and a scalar';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"]},
    {"id": "p", "op": "project", "input": "r", "columns": ["x / 1 AS q", "toTypeName(divide(x, 1)) AS t"]},
    {"id": "s", "op": "sort", "input": "p", "by": ["q"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x / 1 = 9007199254740993"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "b", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 9007199254740992"},
    {"id": "__plan_set_b", "op": "project", "input": "b", "columns": ["x / 1 AS q"]},
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x IN (__plan_set_b)", "sets": ["__plan_set_b"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "b", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 9007199254740992"},
    {"id": "__plan_scalar_b", "op": "project", "input": "b", "columns": ["x / 1 AS q"]},
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x = __plan_scalar_b", "scalars": ["__plan_scalar_b"]}]}$plan$;

SELECT 'A view and an `ALIAS` column keep the division that they were created with';
SELECT DISTINCT toTypeName(q) FROM big_view;
EXPLAIN plan_document = 1 SELECT q FROM big_view; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT y FROM big; -- { serverError NOT_IMPLEMENTED }

SET sql_compatible_division_for_integers = 0;
EXPLAIN plan_document = 1 SELECT q FROM big_view;

SELECT 'The limits for the size of a query';
SET max_ast_elements = 60;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1"}]}$plan$; -- { serverError TOO_BIG_AST }
SET max_ast_elements = 50000, max_ast_depth = 12;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x > negate(negate(negate(negate(negate(negate(negate(negate(1))))))))"}]}$plan$; -- { serverError TOO_DEEP_AST }
SET max_ast_depth = 1000;

DROP VIEW big_view;
DROP TABLE big;
