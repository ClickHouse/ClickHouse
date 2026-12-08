SET enable_parallel_replicas = 0, max_threads = 1, max_block_size = 65536;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 2;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET query_plan_join_swap_table = 0, query_plan_convert_join_to_in = 0, join_use_nulls = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

CREATE TABLE fp_alternating_build (k UInt32, v UInt32) ENGINE = Memory;
INSERT INTO fp_alternating_build VALUES (0, 7), (17, 19);
CREATE TABLE fp_alternating_probe (pos UInt32, k Nullable(UInt32), raw_k UInt32, eligible UInt8) ENGINE = Memory;
INSERT INTO fp_alternating_probe
SELECT number,
       if(number % 2 = 0 AND number != 57344, NULL, if(number % 8192 = 0, 0, 16384 + number % 8192)),
       if(number % 2 = 0, 17, 16384 + number % 8192),
       number % 2 != 0 OR number = 57344
FROM numbers(65536);

-- Only the last cycle exposes the key hidden by the NULL or ON mask in earlier cycles.
SELECT count(), sum(pos), sum(b.v)
FROM fp_alternating_probe AS p ALL INNER JOIN fp_alternating_build AS b ON p.k = b.k;

SELECT count(), sumIf(pos, b.v != 0), sum(b.v)
FROM fp_alternating_probe AS p ALL LEFT JOIN fp_alternating_build AS b ON p.raw_k = b.k AND p.eligible != 0;

DROP TABLE fp_alternating_probe;
DROP TABLE fp_alternating_build;
