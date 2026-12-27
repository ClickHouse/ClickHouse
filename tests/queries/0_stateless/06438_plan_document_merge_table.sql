-- A read of a `Merge` table takes the filter above it into itself. The document cannot lose this filter.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_filter_push_down = 1;

DROP TABLE IF EXISTS merge_export;
DROP TABLE IF EXISTS merge_source;
CREATE TABLE merge_source (v UInt64, w UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO merge_source VALUES (1, 10), (2, 20), (3, 30);
CREATE TABLE merge_export AS merge_source ENGINE = Merge(currentDatabase(), '^merge_source$');

EXPLAIN plan_document = 1 SELECT count() FROM merge_export WHERE v = 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT w FROM merge_export WHERE v = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- without a filter';
SELECT replaceAll(explain, currentDatabase(), 'default') FROM (EXPLAIN plan_document = 1 SELECT sum(w) FROM merge_export);

SELECT '-- a document can read the table with a filter';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "merge_export", "columns": ["w"], "filter": "v = 1"}]}$plan$;

DROP TABLE merge_export;
DROP TABLE merge_source;
