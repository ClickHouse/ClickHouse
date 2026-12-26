-- Tags: no-fasttest
-- Reason: COLLATE requires ICU, which is disabled in the Fast Test build.

SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 1;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_replicated_sort_collation_l;
DROP TABLE IF EXISTS t_replicated_sort_collation_r;

CREATE TABLE t_replicated_sort_collation_l
(
    k UInt64,
    b UInt8,
    title String,
    nt Nullable(String)
)
ENGINE = MergeTree
ORDER BY k;

CREATE TABLE t_replicated_sort_collation_r
(
    k UInt8,
    x UInt64
)
ENGINE = MergeTree
ORDER BY k;

INSERT INTO t_replicated_sort_collation_l
SELECT
    number,
    if(number < 1500, number % 2, 99),
    concat(if(number % 2 = 0, 'A_', 'a_'), toString(cityHash64(number % 700))),
    if(number % 9 = 0, NULL, concat(if(number % 2 = 0, 'B_', 'b_'), toString(cityHash64(number % 500))))
FROM numbers(2000);

INSERT INTO t_replicated_sort_collation_r SELECT 0, number FROM numbers(6);
INSERT INTO t_replicated_sort_collation_r SELECT 1, number FROM numbers(6);
INSERT INTO t_replicated_sort_collation_r SELECT 99, 0;

SELECT 'collate_str_lazy_0', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_collation_l AS l INNER JOIN t_replicated_sort_collation_r AS r ON l.b = r.k ORDER BY l.title ASC COLLATE 'en' LIMIT 500) SETTINGS enable_lazy_columns_replication = 0, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;
SELECT 'collate_str_lazy_1', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_collation_l AS l INNER JOIN t_replicated_sort_collation_r AS r ON l.b = r.k ORDER BY l.title ASC COLLATE 'en' LIMIT 500) SETTINGS enable_lazy_columns_replication = 1, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;

SELECT 'collate_nullable_lazy_0', cityHash64(groupArray(ifNull(nt, '<NULL>'))) FROM (SELECT l.nt AS nt FROM t_replicated_sort_collation_l AS l INNER JOIN t_replicated_sort_collation_r AS r ON l.b = r.k ORDER BY l.nt ASC COLLATE 'en' LIMIT 500) SETTINGS enable_lazy_columns_replication = 0, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;
SELECT 'collate_nullable_lazy_1', cityHash64(groupArray(ifNull(nt, '<NULL>'))) FROM (SELECT l.nt AS nt FROM t_replicated_sort_collation_l AS l INNER JOIN t_replicated_sort_collation_r AS r ON l.b = r.k ORDER BY l.nt ASC COLLATE 'en' LIMIT 500) SETTINGS enable_lazy_columns_replication = 1, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;

DROP TABLE t_replicated_sort_collation_l;
DROP TABLE t_replicated_sort_collation_r;
