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

-- The right side has 251 keys. A round of the waiting rows frees their memory, so the bucket needs no more splits. Their file buffers
-- would not fit into the query memory.
SELECT count(), sum(r.v), sum(r.p) FROM (SELECT toUInt8(number) AS k FROM numbers(100)) AS l ANY INNER JOIN
(
    SELECT toUInt8(number % 251) AS k, number % 251 AS v, toUInt64(1) AS p FROM numbers(1500000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', grace_hash_join_initial_buckets = 1, max_threads = 1, max_block_size = 65536,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, query_plan_join_swap_table = 'false', join_any_take_last_row = 0,
    enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 300000,
    max_memory_usage = 75000000;

-- This join needs only the keys, and a bucket keeps the first block that brings new ones. So a split puts the rest of the last block
-- first: it is the smallest one. With the largest block first, the buckets take more than `max_bytes_in_join`.
SELECT count() FROM (SELECT toUInt128(number * 40) AS k FROM numbers(100)) AS l LEFT ANTI JOIN
(
    SELECT toUInt128(number % 2000) AS k FROM numbers(200000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1, max_block_size = 65536,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, query_plan_join_swap_table = 'false',
    enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 200000,
    max_bytes_in_join = 1300000;
