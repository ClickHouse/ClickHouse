-- Random settings limits: max_block_size=(65536, 65536); query_plan_optimize_join_order_randomize=(0, 0)

-- The first block has one key. The next has distinct keys and 16 MiB of strings.
-- Splitting it needs another copy while the old block is still live. The join fits without that copy.
SELECT sum(length(r.v)) FROM numbers(10) AS l ALL INNER JOIN
(
    SELECT if(number < 65536, toUInt64(0), toUInt64(number - 65535)) AS k, repeat('x', if(number < 65536, 1, 4096)) AS v
    FROM numbers(69632)
) AS r ON l.number = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1, max_block_size = 65536,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, query_plan_join_swap_table = 'false',
    enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 4194304,
    max_memory_usage = 64000000;
