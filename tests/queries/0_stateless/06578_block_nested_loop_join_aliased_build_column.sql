-- A column that the right side of a block nested loop join selects under several names is stored, and counted in
-- `max_bytes_in_join`, once. In each query one copy of the column fits the limits and a copy per name does not.

DROP TABLE IF EXISTS sparse_build;

SET enable_parallel_replicas = 0, query_plan_join_swap_table = 0, max_threads = 1, max_block_size = 65536,
    max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

-- Blocks are stored as they are.
SELECT count(), sum(r.v), sum(r.k) FROM numbers(2) AS l
LEFT JOIN (SELECT number AS v, number AS k FROM numbers(100000)) AS r ON l.number < r.v
SETTINGS max_bytes_in_join = 1200000, cross_join_min_rows_to_compress = 0, cross_join_min_bytes_to_compress = 0;

-- A block is cut into slices, and the slices are compressed.
SELECT count() FROM
(
    EXPLAIN ANALYZE SELECT count(), sum(length(r.v)), sum(length(r.k)) FROM numbers(1) AS l
    LEFT JOIN (SELECT repeat(toString(number), 40) AS v, v AS k FROM numbers(65536)) AS r ON l.number < length(r.v)
    SETTINGS max_bytes_in_join = 25000000, max_bytes_before_external_join = 1250000, cross_join_min_rows_to_compress = 1
)
WHERE explain LIKE '%Spill: no%';

-- A sparse column is converted to a full one. Its 1.6 MB can take up to twice as much, depending on the block sizes,
-- so the limit is between that and the 4.8 MB of three copies.
CREATE TABLE sparse_build (v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse_build SELECT if(number % 50 = 0, number, 0) FROM numbers(200000);
SELECT count(), sum(r.v), sum(r.k), sum(r.m) FROM numbers(1) AS l
LEFT JOIN (SELECT v, v AS k, v AS m FROM sparse_build) AS r ON l.number < r.v + 1
SETTINGS max_bytes_in_join = 4000000;

DROP TABLE sparse_build;
