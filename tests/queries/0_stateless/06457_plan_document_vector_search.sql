-- Tags: no-fasttest
-- no-fasttest: the vector similarity index needs a library that the fast test build does not have.

-- A read by a vector similarity index can return the distances in the internal column `_distance`. A plan document reads
-- the vectors and computes the distances, because a read without the index does not fill that column.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET vector_search_with_rescoring = 0;

DROP TABLE IF EXISTS t_doc_vectors;
CREATE TABLE t_doc_vectors (id UInt32, vector Array(Float32), INDEX by_vector vector TYPE vector_similarity('hnsw', 'L2Distance', 2))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO t_doc_vectors SELECT number, [number, number] FROM numbers(100);

SELECT id FROM t_doc_vectors ORDER BY L2Distance(vector, [7.2, 7.2]) LIMIT 3;

EXPLAIN plan_document = 1
SELECT id FROM t_doc_vectors ORDER BY L2Distance(vector, [7.2, 7.2]) LIMIT 3
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

RUN PLAN $plan${"version": 1, "result": "project_4", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_vectors", "columns": ["id", "vector"]},
  {"id": "project_2", "op": "project", "input": "read_1", "columns": ["L2Distance(vector, [7.2, 7.2]) AS distance", "id"]},
  {"id": "sort_3", "op": "sort", "input": "project_2", "by": ["distance"], "limit": 3},
  {"id": "project_4", "op": "project", "input": "sort_3", "columns": ["id"]}]}$plan$;

DROP TABLE t_doc_vectors;
