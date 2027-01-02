-- A deduplicated `String` column with more than 65536 distinct values has `UInt32` indexes. An index that goes back
-- to an earlier value must not trigger an unsigned overflow in the scan of the used rows (UBSan).

DROP TABLE IF EXISTS t_dedup_large_dict;
CREATE TABLE t_dedup_large_dict (s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_dedup_large_dict
SELECT concat('v', toString(if(number < 300000, 0, if(number < 370000, number - 299999, 69999))))
FROM numbers(370001);

SELECT count(), sum(c)
FROM (SELECT s, count() AS c FROM t_dedup_large_dict GROUP BY s)
SETTINGS deduplicate_strings_on_read = 1,
    deduplicate_strings_on_read_unconditionally = 0,
    deduplicate_strings_on_read_min_compression_ratio = 0,
    max_block_size = 400000, preferred_block_size_bytes = 0,
    use_columns_cache = 0, max_threads = 1,
    optimize_aggregation_in_order = 0;

SELECT count() FROM (SELECT DISTINCT s FROM t_dedup_large_dict)
SETTINGS deduplicate_strings_on_read = 1,
    deduplicate_strings_on_read_unconditionally = 1,
    max_block_size = 400000, preferred_block_size_bytes = 0,
    use_columns_cache = 0, max_threads = 1;

DROP TABLE t_dedup_large_dict;
