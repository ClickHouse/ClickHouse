-- Two `generateULID` calls evaluated back to back in the same block must return different values.
SELECT countIf(a = b) FROM (SELECT generateULID(1) AS a, generateULID(2) AS b FROM numbers(10000)) SETTINGS max_block_size = 1, max_threads = 1;
