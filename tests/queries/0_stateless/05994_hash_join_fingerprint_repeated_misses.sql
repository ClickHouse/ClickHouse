SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 2;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET join_use_nulls = 0;

CREATE TABLE fp_cycle_build (k UInt32, v UInt32) ENGINE = Memory;
INSERT INTO fp_cycle_build VALUES (0, 7), (0, 11), (1, 13);
CREATE TABLE fp_cycle_probe (id UInt64, k UInt32) ENGINE = Memory;
-- Each block repeats 8,192 absent keys, with exceptions at different positions.
INSERT INTO fp_cycle_probe
WITH intDiv(number, 65536) AS phase, number % 65536 AS pos
SELECT number, multiIf(phase = 1 AND pos = 65535, 0,
                       phase = 2 AND pos % 8192 = 8191, 1,
                       phase = 3 AND pos = 8191, 1, 65536 + pos % 8192)
FROM numbers(262144);

-- A mismatch at the very last key must return both build rows.
-- A hit in the first period must be looked up at its actual positions in the suffix.
SELECT intDiv(p.id, 65536) AS phase, count(), countIf(b.v != 0), sum(b.v), sumIf(p.id % 65536, b.v != 0)
FROM fp_cycle_probe AS p ALL LEFT JOIN fp_cycle_build AS b ON p.k = b.k
GROUP BY phase ORDER BY phase;

DROP TABLE fp_cycle_probe;
DROP TABLE fp_cycle_build;
