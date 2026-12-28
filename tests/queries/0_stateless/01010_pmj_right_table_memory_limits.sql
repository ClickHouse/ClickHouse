-- Tags: no-parallel, no-fasttest, no-random-settings

SET max_bytes_in_join = 0;
SET max_rows_in_join = 0;
SET max_memory_usage = 32000000;
SET join_on_disk_max_files_to_merge = 4;

-- Keep the hash join in memory so the result does not depend on concurrent writes to disk.
SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
ANY LEFT JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n
SETTINGS max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0; -- { serverError MEMORY_LIMIT_EXCEEDED }

SET join_algorithm = 'partial_merge';
SET default_max_bytes_in_join = 0;

SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
ANY LEFT JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n; -- { serverError PARAMETER_OUT_OF_BOUND }

-- The two `UInt64` columns on the right need 16 MB. The query must run out of memory before
-- the join can spill, regardless of how much memory the final merge reserves.
SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
ANY LEFT JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n
SETTINGS max_memory_usage = 10000000, max_bytes_in_join = 30000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
ANY LEFT JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n
ORDER BY n
SETTINGS max_bytes_in_join = 10000000;

SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
LEFT JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n
ORDER BY n
SETTINGS max_rows_in_join = 100000;

SET default_max_bytes_in_join = 10000000;

SELECT n, j FROM
(
    SELECT number * 200000 as n FROM numbers(5)
) nums
JOIN (
    SELECT number * 2 AS n, number AS j
    FROM numbers(1000000)
) js2
USING n
ORDER BY n;
