-- The output blocks of a `CROSS JOIN` do not exceed `max_joined_block_size_rows` when the right side fits it exactly.
SET max_threads = 1, query_plan_join_swap_table = 0, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_joined_block_size_bytes = 0;

SELECT max(blockSize()), count() FROM numbers(4) AS l CROSS JOIN numbers(2) AS r SETTINGS max_joined_block_size_rows = 2;
SELECT max(blockSize()), count() FROM numbers(4) AS l CROSS JOIN numbers(1) AS r SETTINGS max_joined_block_size_rows = 1;
SELECT max(blockSize()), count() FROM numbers(4) AS l CROSS JOIN numbers(2) AS r SETTINGS max_joined_block_size_rows = 3;

-- The same with the right side spilled to disk.
SELECT max(blockSize()), count() FROM numbers(4) AS l CROSS JOIN numbers(2) AS r SETTINGS max_joined_block_size_rows = 2, max_rows_in_join = 1;
