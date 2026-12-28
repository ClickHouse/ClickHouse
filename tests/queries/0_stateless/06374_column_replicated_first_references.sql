SET enable_lazy_columns_replication = 1, max_threads = 1, max_block_size = 256;
SET query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0, query_plan_fuse_filter_into_array_join = 0;
SET optimize_distinct_in_order = 0, max_bytes_before_external_distinct = 0, max_bytes_ratio_before_external_distinct = 0;

-- The long middle run crosses several windows of 32 indexes. Positions 0 and 12 hold equal keys.
CREATE TABLE runs (n UInt8, k String, v String, copies Array(UInt8)) ENGINE = Memory;
INSERT INTO runs SELECT number, toString(number % 3), toString(number % 4), range(if(number = 6, 130, 4)) FROM numbers(13);

-- The first query visits consecutive positions. The second leaves a gap and starts each run at copy 1.
SELECT count(), sum(toUInt8(k)), sum(toUInt8(v)) FROM (SELECT DISTINCT k, v FROM runs ARRAY JOIN copies AS r);
SELECT count(), sum(toUInt8(k)), sum(toUInt8(v))
FROM (SELECT DISTINCT k, v FROM runs ARRAY JOIN copies AS r WHERE n != 1 AND r != 0);

-- The maximum follows the long run. Skipping across its end would lose the only '2'.
SELECT count(), min(k), max(k) FROM runs ARRAY JOIN copies AS r WHERE n IN (1, 6, 8);

DROP TABLE runs;
