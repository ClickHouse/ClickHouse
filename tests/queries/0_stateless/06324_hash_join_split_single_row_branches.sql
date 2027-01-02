-- Chunking of the hash join output must not change the join result.
-- Expected behaviour source: src/Core/Settings.cpp, the documentation of
-- `joined_block_split_single_row` ("Allow to chunk hash join result by rows corresponding to
-- single row from left table. [...] Note that `max_joined_block_size_rows != 0` is mandatory
-- for this setting to have effect.") and of `allow_join_right_table_sorting` ("when the right
-- table is reranged, the per-key split controlled by `joined_block_split_single_row` is
-- disabled, so neither `max_joined_block_size_rows` nor `max_joined_block_size_bytes` bounds
-- the number of rows produced for a single left row.").
--
-- Both cases below ask for the per-row split but cannot use it, so each pair of queries has to
-- return the same rows as the query that does not ask for the split at all:
--   * a join on several disjuncts replicates left rows without emitting them by row list;
--   * a reranged (sorted) right table needs the range output logic instead of the per-key split.
-- Every query groups by the left key pair, so a left row that is replicated the wrong number of
-- times, or paired with the wrong right rows, changes the asserted rows and not only a total.
-- `query_plan_optimize_join_order_limit = 0` keeps the written build side, on which the
-- reranging condition of `allow_join_right_table_sorting` depends.

DROP TABLE IF EXISTS t_hj_chunk_left;
DROP TABLE IF EXISTS t_hj_chunk_right;

CREATE TABLE t_hj_chunk_left (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_hj_chunk_right (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a;

-- Each left row matches 10 right rows on `a`, plus exactly one more right row on `b` that has a
-- different `a`, so the second disjunct of the join really adds rows.
INSERT INTO t_hj_chunk_left SELECT number % 4, 1000 + (number % 4 + 1) % 4 FROM numbers(8);
INSERT INTO t_hj_chunk_right SELECT number % 4, 1000 + number, number FROM numbers(40);

-- Several disjuncts, no per-row split: each of the 8 left rows matches 10 + 1 right rows.
SELECT l.a, l.b, count(), sum(r.v)
FROM t_hj_chunk_left AS l ALL INNER JOIN t_hj_chunk_right AS r ON l.a = r.a OR l.b = r.b
GROUP BY l.a, l.b ORDER BY l.a, l.b
SETTINGS join_algorithm = 'hash', query_plan_optimize_join_order_limit = 0,
         enable_lazy_columns_replication = 0, max_joined_block_size_rows = 4,
         max_joined_block_size_bytes = 0, joined_block_split_single_row = 0;

-- The same join with the per-row split asked for: the result may not change.
SELECT l.a, l.b, count(), sum(r.v)
FROM t_hj_chunk_left AS l ALL INNER JOIN t_hj_chunk_right AS r ON l.a = r.a OR l.b = r.b
GROUP BY l.a, l.b ORDER BY l.a, l.b
SETTINGS join_algorithm = 'hash', query_plan_optimize_join_order_limit = 0,
         enable_lazy_columns_replication = 0, max_joined_block_size_rows = 4,
         max_joined_block_size_bytes = 0, joined_block_split_single_row = 1;

-- One key, right table not reranged: each of the 8 left rows matches 10 right rows.
SELECT l.a, l.b, count(), sum(r.v)
FROM t_hj_chunk_left AS l ALL INNER JOIN t_hj_chunk_right AS r ON l.a = r.a
GROUP BY l.a, l.b ORDER BY l.a, l.b
SETTINGS join_algorithm = 'hash', query_plan_optimize_join_order_limit = 0,
         enable_lazy_columns_replication = 0, max_joined_block_size_rows = 4,
         max_joined_block_size_bytes = 0, joined_block_split_single_row = 1,
         allow_join_right_table_sorting = 0, join_to_sort_minimum_perkey_rows = 2,
         join_to_sort_maximum_table_rows = 1000;

-- The same join with the right table reranged by key: the result may not change.
SELECT l.a, l.b, count(), sum(r.v)
FROM t_hj_chunk_left AS l ALL INNER JOIN t_hj_chunk_right AS r ON l.a = r.a
GROUP BY l.a, l.b ORDER BY l.a, l.b
SETTINGS join_algorithm = 'hash', query_plan_optimize_join_order_limit = 0,
         enable_lazy_columns_replication = 0, max_joined_block_size_rows = 4,
         max_joined_block_size_bytes = 0, joined_block_split_single_row = 1,
         allow_join_right_table_sorting = 1, join_to_sort_minimum_perkey_rows = 2,
         join_to_sort_maximum_table_rows = 1000;

DROP TABLE t_hj_chunk_left;
DROP TABLE t_hj_chunk_right;
