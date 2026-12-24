-- A plan document runs with the settings of one query, so a query whose subquery has another value has no document.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET least_greatest_legacy_null_behavior = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

DROP VIEW IF EXISTS view_with_settings;
DROP TABLE IF EXISTS numbers_or_null;
CREATE TABLE numbers_or_null (v Nullable(Int32)) ENGINE = Memory;
INSERT INTO numbers_or_null VALUES (NULL), (1);
CREATE VIEW view_with_settings AS SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1;

-- A subquery, one below another subquery, one without a table, a branch of a union, a `WITH` subquery, a set, a view
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM (SELECT v FROM numbers_or_null LIMIT 5) SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(materialize(NULL::Nullable(Int32)), 2) AS l SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT v AS l FROM numbers_or_null UNION ALL (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1)); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 WITH lowest AS (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1) SELECT l FROM lowest; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT v FROM numbers_or_null WHERE v IN (SELECT least(v, 2) FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM view_with_settings; -- { serverError NOT_IMPLEMENTED }

SELECT '-- The same value as in the query';
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 0);

SELECT '-- The value of the whole query: the document runs with the same value';
EXPLAIN plan_document = 1 SELECT least(v, 2) AS l FROM numbers_or_null ORDER BY l SETTINGS least_greatest_legacy_null_behavior = 1;
SELECT least(v, 2) AS l FROM numbers_or_null ORDER BY l SETTINGS least_greatest_legacy_null_behavior = 1;
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "numbers_or_null", "columns": ["v"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["least(v, 2) AS l"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["l"]}]}' SETTINGS least_greatest_legacy_null_behavior = 1;

DROP VIEW view_with_settings;
DROP TABLE numbers_or_null;
