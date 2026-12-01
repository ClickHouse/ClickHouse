SET max_threads = 1, max_block_size = 3, allow_deprecated_error_prone_window_functions = 1,
    query_plan_execute_functions_after_sorting = 1;

SELECT number, concurrent
FROM
(
    SELECT number, runningConcurrency(toDateTime(number), toDateTime(number + 10)) AS concurrent
    FROM numbers(3)
)
ORDER BY number DESC;

SELECT number, next_number
FROM (SELECT number, neighbor(toInt64(number), 1, -1) AS next_number FROM numbers(3))
ORDER BY number DESC;

SELECT number, row_in_block
FROM (SELECT number, rowNumberInBlock() AS row_in_block FROM numbers(3))
ORDER BY number DESC;

-- The input has a block of three rows followed by a block of two.
SELECT number, block_size
FROM (SELECT number, blockSize() AS block_size FROM numbers(5))
ORDER BY number DESC;

-- Compare changes between block numbers because the starting number can vary.
SELECT arraySlice(arrayDifference(groupArray(b)), 2)
FROM
(
    SELECT number, b
    FROM (SELECT number, blockNumber() AS b FROM numbers(4))
    ORDER BY number DESC
)
SETTINGS max_block_size = 2;
