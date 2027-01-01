-- Tags: no-fasttest
-- no-fasttest: needs the tensor library

-- The memory of the tensor library is reported for each query. It is the maximum of the blocks, not their sum.

SET allow_experimental_fixed_array_type = 1;
SET log_queries = 1, max_threads = 1, max_block_size = 100;

WITH [[1, 2], [3, 4]]::FixedArray(2, 2, Float32) AS w
SELECT sum(einsum('j,jk->k', einsum('j,jk->k', [number % 3, 1]::FixedArray(2, Float32), w), w)[1]) FROM numbers(100)
SETTINGS log_comment = '06512_one_block';

WITH [[1, 2], [3, 4]]::FixedArray(2, 2, Float32) AS w
SELECT sum(einsum('j,jk->k', einsum('j,jk->k', [number % 3, 1]::FixedArray(2, Float32), w), w)[1]) FROM numbers(1000)
SETTINGS log_comment = '06512_ten_blocks';

SYSTEM FLUSH LOGS query_log;

SELECT uniqExact(log_comment), min(bytes) > 0, uniqExact(bytes)
FROM
(
    -- The results are on the GPU if there is one.
    SELECT log_comment, ProfileEvents['TensorGraphPeakHostBytes'] + ProfileEvents['TensorGraphPeakGPUBytes'] AS bytes
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06512_one_block', '06512_ten_blocks') AND event_date >= yesterday()
);
