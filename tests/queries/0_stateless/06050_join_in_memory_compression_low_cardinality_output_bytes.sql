-- With `enable_join_in_memory_compression`, the output block size is estimated from the size the stored columns take
-- in the output. An output block copies the `LowCardinality` dictionary values its rows use again, so they cannot be
-- amortized over the whole right side, or a single block gets a dictionary larger than `max_joined_block_size_bytes`.
-- Here `z` is compressed, and `v` stays a `LowCardinality` column of 128 distinct values of 1000 bytes each.

-- `joined_block_split_single_row` requires a non-zero row limit, so it cannot be on here.
SET joined_block_split_single_row = 0;

SELECT
    max(toUInt64(extract(s, 'Unique[(]size = ([0-9]+)'))) * 1000 <= 65536 AS dictionary_fits,
    count()
FROM
(
    SELECT dumpColumnStructure(tuple(l.number, r.v, r.z)) AS s
    FROM numbers(4096) AS l
    INNER JOIN
    (
        SELECT number % 1024 AS k,
               toLowCardinality(rightPad(toString(number % 128), 1000, 'x')) AS v,
               number % 7 AS z
        FROM numbers(4096)
    ) AS r ON l.number % 1024 = r.k
)
SETTINGS join_algorithm = 'hash', max_threads = 1, max_block_size = 4096,
    max_joined_block_size_rows = 0, max_joined_block_size_bytes = 65536,
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0,
    enable_hash_join_row_store = 0, enable_join_runtime_filters = 0,
    max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0,
    enable_join_in_memory_compression = 1, join_in_memory_compression_min_bytes = 0;
