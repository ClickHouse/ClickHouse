-- With `enable_join_in_memory_compression`, the right side is stored compressed, and the output block size is estimated
-- from the size the stored columns take in the output. A `ColumnReplicated` column (from `ARRAY JOIN` with
-- `enable_lazy_columns_replication`) keeps every distinct value once, while the output repeats it for every row,
-- so the estimate must count the expanded values, or the output blocks exceed `max_joined_block_size_bytes` many times.

-- `joined_block_split_single_row` requires a non-zero row limit, so it cannot be on here.
SET joined_block_split_single_row = 0;

SELECT max(bs * b) <= 65536, count()
FROM
(
    SELECT blockSize() AS bs, byteSize(r.v) AS b
    FROM (SELECT number % 1024 AS k FROM numbers(4096)) AS l
    INNER JOIN
    (
        SELECT number * 64 + n % 64 AS k,
               rightPad(toString(number), 1024, 'x') AS v
        FROM numbers(16) ARRAY JOIN range(128) AS n
    ) AS r ON l.k = r.k
)
SETTINGS join_algorithm = 'hash', max_threads = 1, max_block_size = 4096,
    max_joined_block_size_rows = 0, max_joined_block_size_bytes = 65536,
    enable_lazy_columns_replication = 1,
    query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0,
    max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0,
    enable_join_in_memory_compression = 1, join_in_memory_compression_min_bytes = 0;
