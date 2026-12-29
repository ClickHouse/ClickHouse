-- `MergeSorter` keeps replicated sort keys in `ColumnReplicated` instead of materializing every chunk upfront
-- before merging, bounding peak memory under `ORDER BY ... LIMIT` over replicated JOIN columns.

SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 1;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET optimize_read_in_order = 1;

DROP TABLE IF EXISTS t_replicated_sort_l;
DROP TABLE IF EXISTS t_replicated_sort_r;

CREATE TABLE t_replicated_sort_l
(
    k UInt64,
    b UInt8,
    title String,
    nt Nullable(String)
)
ENGINE = MergeTree
ORDER BY k;

CREATE TABLE t_replicated_sort_r
(
    k UInt8,
    x UInt64
)
ENGINE = MergeTree
ORDER BY k;

INSERT INTO t_replicated_sort_l
SELECT
    number,
    number % 2,
    repeat(toString(cityHash64(number)), 20),
    if(number % 11 = 0, NULL, concat('v_', toString(cityHash64(number % 5000))))
FROM numbers(150000);

INSERT INTO t_replicated_sort_r SELECT number % 2, number FROM numbers(16);

-- 150k * 8 replicated ~640B strings (~768 MiB materialized): keeping sort keys replicated fits well inside 256 MiB.
SELECT count(), min(title) < max(title)
FROM
(
    SELECT l.title AS title
    FROM t_replicated_sort_l AS l
    INNER JOIN t_replicated_sort_r AS r ON l.b = r.k
    ORDER BY l.title
    LIMIT 100000
)
SETTINGS
    enable_lazy_columns_replication = 1,
    max_threads = 1,
    max_block_size = 65536,
    max_joined_block_size_rows = 65536,
    use_top_k_dynamic_filtering = 0,
    max_untracked_memory = 0,
    max_bytes_before_remerge_sort = 1000000000,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '256Mi';

-- Parity across single-key, Nullable, multi-key with JIT enabled, mixed LEFT JOIN chunks, and DISTINCT.
TRUNCATE TABLE t_replicated_sort_l;
TRUNCATE TABLE t_replicated_sort_r;

INSERT INTO t_replicated_sort_l
SELECT
    number,
    if(number < 1500, number % 2, 99),
    repeat(toString(cityHash64(number % 700)), 4),
    if(number % 9 = 0, NULL, concat('v_', toString(cityHash64(number % 500))))
FROM numbers(2000);

INSERT INTO t_replicated_sort_r SELECT 0, number FROM numbers(6);
INSERT INTO t_replicated_sort_r SELECT 1, number FROM numbers(6);
INSERT INTO t_replicated_sort_r SELECT 99, 0;

SELECT 'single_asc_limit_lazy_0', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 500) SETTINGS enable_lazy_columns_replication = 0, max_threads = 2, max_block_size = 256;
SELECT 'single_asc_limit_lazy_1', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 500) SETTINGS enable_lazy_columns_replication = 1, max_threads = 2, max_block_size = 256;

SELECT 'nullable_desc_lazy_0', cityHash64(groupArray(ifNull(nt, '<NULL>'))) FROM (SELECT l.nt AS nt FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.nt DESC NULLS LAST LIMIT 500) SETTINGS enable_lazy_columns_replication = 0, max_threads = 2, max_block_size = 256;
SELECT 'nullable_desc_lazy_1', cityHash64(groupArray(ifNull(nt, '<NULL>'))) FROM (SELECT l.nt AS nt FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.nt DESC NULLS LAST LIMIT 500) SETTINGS enable_lazy_columns_replication = 1, max_threads = 2, max_block_size = 256;

SELECT 'jit_mixed_lazy_0', cityHash64(groupArray((title, x))) FROM (SELECT l.title AS title, r.x AS x FROM t_replicated_sort_l AS l LEFT JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC, r.x ASC LIMIT 600) SETTINGS enable_lazy_columns_replication = 0, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 1, max_block_size = 256, max_bytes_before_remerge_sort = 50000;
SELECT 'jit_mixed_lazy_1', cityHash64(groupArray((title, x))) FROM (SELECT l.title AS title, r.x AS x FROM t_replicated_sort_l AS l LEFT JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC, r.x ASC LIMIT 600) SETTINGS enable_lazy_columns_replication = 1, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 1, max_block_size = 256, max_bytes_before_remerge_sort = 50000;

SELECT 'jit_single_lazy_0', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 500) SETTINGS enable_lazy_columns_replication = 0, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;
SELECT 'jit_single_lazy_1', cityHash64(groupArray(title)) FROM (SELECT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 500) SETTINGS enable_lazy_columns_replication = 1, compile_sort_description = 1, min_count_to_compile_sort_description = 0, max_threads = 2, max_block_size = 256;

SELECT 'distinct_lazy_0', cityHash64(groupArray(title)) FROM (SELECT DISTINCT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 200) SETTINGS enable_lazy_columns_replication = 0, max_threads = 1, max_block_size = 256, max_bytes_before_remerge_sort = 50000;
SELECT 'distinct_lazy_1', cityHash64(groupArray(title)) FROM (SELECT DISTINCT l.title AS title FROM t_replicated_sort_l AS l INNER JOIN t_replicated_sort_r AS r ON l.b = r.k ORDER BY l.title ASC LIMIT 200) SETTINGS enable_lazy_columns_replication = 1, max_threads = 1, max_block_size = 256, max_bytes_before_remerge_sort = 50000;

DROP TABLE t_replicated_sort_l;
DROP TABLE t_replicated_sort_r;

-- Regression tests: downstream AggregatingInOrderTransform and LimitTransform/FractionalLimitTransform
-- WITH TIES must receive non-replicated sort key columns across emitted chunks.
DROP TABLE IF EXISTS t_replicated_contract_l;
DROP TABLE IF EXISTS t_replicated_contract_r;

CREATE TABLE t_replicated_contract_l (k UInt8, s String) ENGINE = Memory;
CREATE TABLE t_replicated_contract_r (k UInt8) ENGINE = Memory;
INSERT INTO t_replicated_contract_l VALUES (0, 'b'), (0, 'a');
INSERT INTO t_replicated_contract_r VALUES (0), (0);

SELECT 'agg_in_order_0', l.s, count()
FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
GROUP BY l.s
ORDER BY l.s
SETTINGS force_aggregation_in_order = 1, enable_lazy_columns_replication = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_joined_block_size_rows = 65536, optimize_read_in_order = 0;

SELECT 'agg_in_order_1', l.s, count()
FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
GROUP BY l.s
ORDER BY l.s
SETTINGS force_aggregation_in_order = 1, enable_lazy_columns_replication = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_joined_block_size_rows = 65536, optimize_read_in_order = 0;

SELECT 'limit_with_ties_0', s FROM (
    SELECT l.s AS s
    FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
    ORDER BY l.s
    LIMIT 3 WITH TIES
) SETTINGS enable_lazy_columns_replication = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_block_size = 3, max_joined_block_size_rows = 65536, use_top_k_dynamic_filtering = 0, optimize_read_in_order = 0;

SELECT 'limit_with_ties_1', s FROM (
    SELECT l.s AS s
    FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
    ORDER BY l.s
    LIMIT 3 WITH TIES
) SETTINGS enable_lazy_columns_replication = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_block_size = 3, max_joined_block_size_rows = 65536, use_top_k_dynamic_filtering = 0, optimize_read_in_order = 0;

SELECT 'frac_limit_with_ties_0', s FROM (
    SELECT l.s AS s
    FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
    ORDER BY l.s
    LIMIT 0.5 WITH TIES
) SETTINGS enable_lazy_columns_replication = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_block_size = 3, max_joined_block_size_rows = 65536, use_top_k_dynamic_filtering = 0, optimize_read_in_order = 0;

SELECT 'frac_limit_with_ties_1', s FROM (
    SELECT l.s AS s
    FROM t_replicated_contract_l AS l INNER JOIN t_replicated_contract_r AS r ON l.k = r.k
    ORDER BY l.s
    LIMIT 0.5 WITH TIES
) SETTINGS enable_lazy_columns_replication = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, max_threads = 1, max_block_size = 3, max_joined_block_size_rows = 65536, use_top_k_dynamic_filtering = 0, optimize_read_in_order = 0;

DROP TABLE t_replicated_contract_l;
DROP TABLE t_replicated_contract_r;

-- Regression test: skewed JOIN with low row ratio (~1.10x) where a few 4 KiB strings repeat 100x.
-- Must keep the sort key replicated based on byte expansion and succeed within 128 MiB.
DROP TABLE IF EXISTS t_replicated_skewed_l;
DROP TABLE IF EXISTS t_replicated_skewed_r;

CREATE TABLE t_replicated_skewed_l (k UInt64, b UInt8, title String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_replicated_skewed_r (k UInt8, x UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_replicated_skewed_l
SELECT
    number,
    if(number % 1000 = 0, 0, 1),
    if(number % 1000 = 0, repeat('z', 4096), toString(number))
FROM numbers(600000);
INSERT INTO t_replicated_skewed_r SELECT 0, number FROM numbers(100);
INSERT INTO t_replicated_skewed_r VALUES (1, 0);

SELECT 'skewed_low_ratio_lazy_1', count(), min(title) < max(title)
FROM
(
    SELECT l.title AS title
    FROM t_replicated_skewed_l AS l
    INNER JOIN t_replicated_skewed_r AS r ON l.b = r.k
    ORDER BY l.title
    LIMIT 100000
)
SETTINGS
    enable_lazy_columns_replication = 1,
    query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 1,
    join_algorithm = 'hash',
    max_threads = 1,
    max_block_size = 65536,
    max_joined_block_size_rows = 65536,
    use_top_k_dynamic_filtering = 0,
    max_bytes_before_remerge_sort = 50000000,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '128Mi';

DROP TABLE t_replicated_skewed_l;
DROP TABLE t_replicated_skewed_r;
