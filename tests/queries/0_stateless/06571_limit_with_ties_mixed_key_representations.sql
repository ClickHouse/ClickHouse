-- The sort key of LIMIT ... WITH TIES can be full in one chunk and replicated or sparse in the next one.

SET max_threads = 1, max_block_size = 1, optimize_read_in_order = 1;
SET enable_lazy_columns_replication = 1, query_plan_read_in_order_through_join = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS s;

CREATE TABLE l (k String, id UInt64) ENGINE = MergeTree ORDER BY (k, id) SETTINGS index_granularity = 1;
CREATE TABLE r (id UInt64) ENGINE = Memory;
INSERT INTO l VALUES ('a', 0), ('a', 1), ('b', 2), ('b', 3);
INSERT INTO r VALUES (0), (0), (3), (3);

SELECT 'replicated, then full';
SELECT k FROM l LEFT JOIN r USING (id) ORDER BY k LIMIT 1 WITH TIES;
SELECT 'full, then replicated';
SELECT k FROM l LEFT JOIN r USING (id) ORDER BY k LIMIT 4 WITH TIES;
SELECT 'fractional limit';
SELECT k FROM l LEFT JOIN r USING (id) ORDER BY k LIMIT 0.3 WITH TIES;
SELECT 'constant in every chunk after the filter';
SELECT k FROM l LEFT JOIN r USING (id) WHERE k = 'a' ORDER BY k LIMIT 1 WITH TIES
SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

-- A function of a sparse key is sparse for a chunk with default values and full for a chunk without them.
CREATE TABLE s (d Date, i UInt64) ENGINE = MergeTree ORDER BY (d, i)
SETTINGS index_granularity = 1, ratio_of_defaults_for_sparse_serialization = 0.9, min_bytes_for_wide_part = 0;
INSERT INTO s SELECT if(number < 19, toDate(0), toDate('2020-10-10')), number FROM numbers(20);

SELECT 'sparse, then full';
SELECT count() FROM (SELECT toStartOfMonth(d) AS m FROM s ORDER BY m LIMIT 1 WITH TIES);
SELECT 'sparse, then full, fractional limit';
SELECT count() FROM (SELECT toStartOfMonth(d) AS m FROM s ORDER BY m LIMIT 0.05 WITH TIES);

DROP TABLE l;
DROP TABLE r;
DROP TABLE s;
