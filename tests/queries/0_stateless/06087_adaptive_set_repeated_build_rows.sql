-- The build hashes the keys of some kinds whole: strings of 16 bytes or more, and rows of several columns. A stream
-- compares each such row with the row before it, and a row with the same bytes gets no hash. A stream compares from
-- its start, stops after a block of rows in which fewer than one row in 8 repeats, and starts again when the
-- fingerprints of a block repeat as often. Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- Long strings in runs of 16: a small set that one thread fills from the held chunks, a partitioned set, and a set on
-- disk.
SELECT 'runs, small set', count() FROM numbers(2000)
WHERE concat('https://example.com/', toString(number)) IN (SELECT concat('https://example.com/', toString(intDiv(number, 16))) FROM numbers(10000));
SELECT 'runs, partitioned set', count() FROM numbers(200000)
WHERE concat('https://example.com/', toString(number)) IN (SELECT concat('https://example.com/', toString(intDiv(number, 16))) FROM numbers_mt(2000000));
SELECT 'runs, on disk', count() FROM numbers(200000)
WHERE concat('https://example.com/', toString(number)) IN (SELECT concat('https://example.com/', toString(intDiv(number, 16))) FROM numbers_mt(2000000))
SETTINGS max_bytes_before_external_set = 1;

-- Runs of `NULL` among the runs: the rows with `NULL` are not keys.
SELECT 'runs with NULL', count() FROM numbers(200000)
WHERE concat('https://example.com/', toString(number))
    IN (SELECT if(intDiv(number, 16) % 10 = 0, NULL, concat('https://example.com/', toString(intDiv(number, 16)))) FROM numbers_mt(2000000));

-- Runs, then distinct keys, which stop the comparison, then runs again, which start it again.
SELECT 'runs come and go', count() FROM numbers(200000)
WHERE concat('https://example.com/', toString(number))
    IN (SELECT concat('https://example.com/', toString(if(number % 49152 < 16384 OR number % 49152 >= 32768, intDiv(number, 16), number + 100000000)))
        FROM numbers_mt(2000000));

-- Strings of up to 15 bytes get their fingerprints without a hash, so they are never compared.
SELECT 'short strings in runs', count() FROM numbers(200000)
WHERE toString(number) IN (SELECT toString(intDiv(number, 16)) FROM numbers_mt(2000000));

-- Rows of a number and a string, with `NULL` in some, and `FixedString` keys too long to pack.
SELECT 'rows in runs', count() FROM numbers(200000)
WHERE (number, toString(number))
    IN (SELECT intDiv(number, 16), if(intDiv(number, 16) % 10 = 0, NULL, toString(intDiv(number, 16))) FROM numbers_mt(2000000));
SELECT 'fixed strings in runs', count() FROM numbers(200000)
WHERE toFixedString(toString(number), 40) IN (SELECT toFixedString(toString(intDiv(number, 16)), 40) FROM numbers_mt(2000000));
