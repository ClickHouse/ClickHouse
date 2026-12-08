SET enable_parallel_replicas = 0, max_threads = 1, max_block_size = 65536;
SET join_algorithm = 'hash', hash_join_layout = 'serial', experimental_join_fingerprint_mode = 2;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET query_plan_join_swap_table = 0, query_plan_convert_join_to_in = 0, join_use_nulls = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

CREATE TABLE fp_masked_build (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_masked_build SELECT number, number + 1 FROM numbers(16384);

-- At the start of each cycle, the key can match. Only its last occurrence reaches the map.
CREATE TABLE fp_masked_probe (pos UInt64, nullable_k Nullable(UInt64), masked_k UInt64, eligible UInt8) ENGINE = Memory;
INSERT INTO fp_masked_probe
SELECT number, if(number % 8192 = 0 AND number != 57344, NULL, if(number % 8192 = 0, 0, 16384 + number % 8192)),
       if(number % 8192 = 0, 17, 16384 + number % 8192), number % 8192 != 0 OR number = 57344
FROM numbers(65536);

SELECT count(), sum(pos), sum(b.v)
FROM fp_masked_probe AS p ALL INNER JOIN fp_masked_build AS b ON p.nullable_k = b.k;

SELECT count(), sumIf(pos, b.v != 0), sum(b.v)
FROM fp_masked_probe AS p ALL LEFT JOIN fp_masked_build AS b ON p.masked_k = b.k AND p.eligible != 0;

DROP TABLE fp_masked_probe;
DROP TABLE fp_masked_build;
