-- A LIMIT with OFFSET must not drop rows before a function that depends on the other rows.

SELECT x, rn FROM (SELECT number AS x, rowNumberInAllBlocks() AS rn FROM numbers(20)) LIMIT 5 OFFSET 10;
SELECT number, rowNumberInAllBlocks() FROM numbers(20) LIMIT 10, 3;
SELECT number, rowNumberInBlock() FROM numbers(20) LIMIT 3 OFFSET 10;
SELECT x, runningDifference(x) FROM (SELECT number * number AS x FROM numbers(20)) LIMIT 3 OFFSET 10 SETTINGS allow_deprecated_error_prone_window_functions = 1;
SELECT x, neighbor(x, 1) FROM (SELECT arrayJoin(range(20)) AS x) LIMIT 3 OFFSET 10 SETTINGS allow_deprecated_error_prone_window_functions = 1;

-- The same over a sort: the function sees every sorted row, so a sort below it is not limited.
SELECT x, rowNumberInAllBlocks() FROM (SELECT number AS x FROM numbers(20) ORDER BY x DESC) LIMIT 3 OFFSET 10;
SELECT x, neighbor(x, 1) FROM (SELECT number AS x FROM numbers(20) ORDER BY x DESC) LIMIT 3 OFFSET 10 SETTINGS allow_deprecated_error_prone_window_functions = 1;

-- Without OFFSET the function sees the same rows.
SELECT number, rowNumberInAllBlocks() FROM numbers(20) LIMIT 3;
