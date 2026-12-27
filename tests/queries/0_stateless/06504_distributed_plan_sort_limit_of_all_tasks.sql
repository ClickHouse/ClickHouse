-- Each task of a distributed sort with a limit keeps its first rows, so the merged rows are more than the limit. A step
-- between the sort and the final `LIMIT`, such as a negative `OFFSET`, must get only the first rows of all tasks.

DROP TABLE IF EXISTS numbers_2;
CREATE TABLE numbers_2 (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO numbers_2 SELECT number * 2 FROM numbers(1000);

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_default_reader_bucket_count = 4, distributed_plan_max_rows_to_broadcast = 0;
SET param__internal_cascades_cluster_node_count = 4;
SET query_plan_remove_unused_columns = 1, query_plan_merge_expressions = 1;

SET enable_cascades_optimizer = 0;
EXPLAIN SELECT x FROM numbers_2 ORDER BY x WITH FILL LIMIT 3 OFFSET -1;
-- The final `LIMIT` is directly above the sort, so no other limit is needed.
EXPLAIN SELECT x FROM numbers_2 ORDER BY x LIMIT 3 OFFSET 1;

SELECT 'negative offset';
SELECT x FROM numbers_2 ORDER BY x LIMIT 3 OFFSET -1;
SELECT 'negative offset, fill';
SELECT x FROM numbers_2 ORDER BY x WITH FILL LIMIT 3 OFFSET -1;
SELECT 'fill';
SELECT x FROM numbers_2 ORDER BY x WITH FILL LIMIT 3 OFFSET 1;
SELECT 'fewer rows than the limit';
SELECT x FROM numbers_2 WHERE x % 700 = 2 ORDER BY x LIMIT 5 OFFSET -1;
SELECT 'exact_rows_before_limit';
SELECT x FROM numbers_2 ORDER BY x LIMIT 3 OFFSET -1 SETTINGS exact_rows_before_limit = 1;

SET enable_cascades_optimizer = 1;
SELECT 'Cascades';
SELECT x FROM numbers_2 ORDER BY x LIMIT 3 OFFSET -1;
SELECT x FROM numbers_2 ORDER BY x WITH FILL LIMIT 3 OFFSET -1;

DROP TABLE numbers_2;
