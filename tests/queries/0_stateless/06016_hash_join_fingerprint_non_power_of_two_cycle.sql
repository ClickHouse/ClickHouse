SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 2;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET join_use_nulls = 0;

CREATE TABLE fp_prime_build (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_prime_build VALUES (1, 7), (1, 11);
CREATE TABLE fp_prime_probe (id UInt64, k UInt64) ENGINE = Memory;

-- Only the last row of the second block matches. In the third block the prefix itself contains hits.
-- The fourth block repeats pairs of misses until an interruption, then matches again at the end.
INSERT INTO fp_prime_probe
WITH intDiv(number, 65536) AS phase, number % 65536 AS pos
SELECT number, multiIf(phase = 1 AND pos = 65535, 1,
                       phase = 2 AND pos % 8191 = 8190, 1,
                       phase = 3 AND pos IN (50003, 65535), 1,
                       phase = 3, 65536 + intDiv(pos % 8190, 2),
                       65536 + pos % 8191)
FROM numbers(262144);

SELECT intDiv(p.id, 65536) AS phase, count(), countIf(b.v != 0), sum(b.v), sumIf(p.id % 65536, b.v != 0)
FROM fp_prime_probe AS p ALL LEFT JOIN fp_prime_build AS b ON p.k = b.k
GROUP BY phase ORDER BY phase;

DROP TABLE fp_prime_probe;
DROP TABLE fp_prime_build;
