-- The number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- describes the rows of its table. In a join of several tables it counts only for a table that is itself an input of
-- the join that is being estimated: a join with another table before can leave the rows with other keys than most.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS ids;
DROP TABLE IF EXISTS ones;

-- 99900 rows with the key 1, then 100 rows with unique keys: about one value by the size of the column.
CREATE TABLE fact (id UInt32 STATISTICS(uniq), k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO fact SELECT number, if(number < 99900, 1, number) FROM numbers(100000);

-- The 100 rows of `fact` with unique keys.
CREATE TABLE ids (id UInt32)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO ids SELECT number FROM numbers(99900, 100);

-- 10000 rows with the key 1.
CREATE TABLE ones (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO ones SELECT number, 1 FROM numbers(10000);

SELECT 'The join with `ids` leaves the 100 rows of `fact` whose keys are not in `ones`: rows of the join of the three tables', count()
FROM fact JOIN ids ON fact.id = ids.id JOIN ones ON fact.k = ones.k;

SELECT 'The estimated rows of that join, by each algorithm of the join order: not the 100 rows times the 10000 rows of `ones`.';
SELECT 'dpsub', extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN ids ON fact.id = ids.id JOIN ones ON fact.k = ones.k)
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub';
SELECT 'dpsize', extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN ids ON fact.id = ids.id JOIN ones ON fact.k = ones.k)
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsize';
SELECT 'dphyp', extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN ids ON fact.id = ids.id JOIN ones ON fact.k = ones.k)
SETTINGS query_plan_optimize_join_order_algorithm = 'dphyp';
SELECT 'greedy', extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN ids ON fact.id = ids.id JOIN ones ON fact.k = ones.k)
SETTINGS query_plan_optimize_join_order_algorithm = 'greedy';

-- The join is not run: it has 99900 * 10000 = 999000000 rows.
SELECT 'The join of the two tables themselves takes the numbers of both keys: every row of `ones` joins most rows of `fact`.';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN ones ON fact.k = ones.k);

DROP TABLE fact;
DROP TABLE ids;
DROP TABLE ones;
