-- The server computes equal texts in one node of a document one time, so two calls of `rand` with different values must
-- not get the same text.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS some_rows;
CREATE TABLE some_rows (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO some_rows SELECT number FROM numbers(10);

SELECT countIf(a = generateUUIDv4()) FROM (SELECT generateUUIDv4() AS a FROM some_rows);
EXPLAIN plan_document = 1 SELECT countIf(a = generateUUIDv4()) FROM (SELECT generateUUIDv4() AS a FROM some_rows); -- { serverError NOT_IMPLEMENTED }

SELECT 'one call with two uses, and calls with different arguments';
EXPLAIN plan_document = 1 SELECT a, a AS b, rand(1) = rand(2) AS c FROM (SELECT rand() AS a FROM some_rows);

DROP TABLE some_rows;
