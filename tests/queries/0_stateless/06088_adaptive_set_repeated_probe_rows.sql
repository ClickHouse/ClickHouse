-- A probe of a set whose keys carry tags, strings of 16 bytes or more and rows of several columns, compares each row
-- with the row before it, and a repeated row takes the answer of that row. Each block of probes starts comparing,
-- stops after a block of 1,024 rows in which fewer than one row in 8 repeats, and starts again when the fingerprints
-- or the tags that the next blocks compute anyway repeat as often. The runs of 24 rows cross the blocks, and runs of
-- keys that the set has alternate with runs of keys that it does not have. Each count matches the ordinary set.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 65536;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- Long strings. Most probes miss, so the filter of tags settles them; all probes match, so the filter is skipped; and
-- runs that stop and start again, in both cases.
SELECT 'strings, mostly absent', count() FROM numbers(1000000)
WHERE concat('https://example.com/', toString(intDiv(number, 24))) IN (SELECT concat('https://example.com/', toString(number * 16)) FROM numbers(100000));
SELECT 'strings, all present', count() FROM numbers(1000000)
WHERE concat('https://example.com/', toString(intDiv(number, 24) % 100000)) IN (SELECT concat('https://example.com/', toString(number)) FROM numbers(100000));
SELECT 'strings, mostly absent, runs come and go', count() FROM numbers(1000000)
WHERE concat('https://example.com/', toString(if(number % 30720 < 10240 OR number % 30720 >= 20480, intDiv(number, 24), number + 100000000)))
    IN (SELECT concat('https://example.com/', toString(number * 16)) FROM numbers(100000));
SELECT 'strings, all present, runs come and go', count() FROM numbers(1000000)
WHERE concat('https://example.com/', toString(if(number % 30720 < 10240 OR number % 30720 >= 20480, intDiv(number, 24), number) % 100000))
    IN (SELECT concat('https://example.com/', toString(number)) FROM numbers(100000));

-- Strings of up to 15 bytes among the long ones: only the long ones are compared.
SELECT 'short and long strings', count() FROM numbers(1000000)
WHERE if(intDiv(number, 24) % 3 = 0, toString(intDiv(number, 24)), concat('https://example.com/', toString(intDiv(number, 24))))
    IN (SELECT if(number % 3 = 0, toString(number), concat('https://example.com/', toString(number))) FROM numbers(100000) WHERE number % 16 < 4);

-- Rows of a number and a string, in the same cases as the strings.
SELECT 'rows, mostly absent', count() FROM numbers(1000000)
WHERE (intDiv(number, 24), toString(intDiv(number, 24))) IN (SELECT number * 16, toString(number * 16) FROM numbers(100000));
SELECT 'rows, all present', count() FROM numbers(1000000)
WHERE (intDiv(number, 24) % 100000, toString(intDiv(number, 24) % 100000)) IN (SELECT number, toString(number) FROM numbers(100000));
SELECT 'rows, mostly absent, runs come and go', count() FROM numbers(1000000)
WHERE (if(number % 30720 < 10240 OR number % 30720 >= 20480, intDiv(number, 24), number + 100000000), 'a')
    IN (SELECT number * 16, 'a' FROM numbers(100000));
SELECT 'rows, all present, runs come and go', count() FROM numbers(1000000)
WHERE (if(number % 30720 < 10240 OR number % 30720 >= 20480, intDiv(number, 24), number) % 100000, 'a')
    IN (SELECT number, 'a' FROM numbers(100000));
