-- A document has the condition of the query, not the internal column of the text index that can replace it.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;

DROP TABLE IF EXISTS text_index_export;
CREATE TABLE text_index_export (id UInt64, s String, INDEX i s TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO text_index_export SELECT number, concat('word', number % 7, ' other', number % 5) FROM numbers(1000);

SELECT sum(id) FROM text_index_export WHERE hasToken(s, 'word3');
EXPLAIN plan_document = 1 SELECT sum(id) FROM text_index_export WHERE hasToken(s, 'word3');
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "text_index_export", "columns": ["id", "s"], "filter": "hasToken(s, 'word3')"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(id) AS total"]}]}$plan$;

DROP TABLE text_index_export;
