-- The merge of sorted chunks in `MergeSorter` inserts the rows of the columns that are not of a fixed size, like
-- `Nullable`, `String` or `Array`, in batches. The key `number` makes the order of the rows unique.
SET max_threads = 1, max_bytes_ratio_before_external_sort = 0, max_bytes_before_external_sort = 0;

DROP TABLE IF EXISTS t_merge_sorter_deferred_rows;

CREATE TABLE t_merge_sorter_deferred_rows
(
    number UInt64,
    k UInt16,
    u UInt64,
    f FixedString(3),
    n Nullable(UInt64),
    s String,
    a Array(UInt32),
    lc LowCardinality(String),
    ns Nullable(String),
    t Tuple(UInt8, String)
)
ENGINE = Memory;

INSERT INTO t_merge_sorter_deferred_rows SELECT
    number,
    cityHash64(number) % 1000,
    number * 7,
    toFixedString(toString(number % 1000), 3),
    if(number % 7 = 0, NULL, number * 3),
    toString(cityHash64(number, 1)),
    range(number % 5),
    toString(number % 13),
    if(number % 3 = 0, NULL, toString(number % 11)),
    (number % 200, toString(number % 9))
FROM numbers(20000)
SETTINGS max_block_size = 777, min_insert_block_size_rows = 777, min_insert_block_size_bytes = 0, max_insert_block_size = 777;

-- Output blocks of more than 256 rows taken one by one from different chunks.
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorter_deferred_rows ORDER BY k, number SETTINGS max_block_size = 1000);
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorter_deferred_rows ORDER BY n DESC, number SETTINGS max_block_size = 1000);
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorter_deferred_rows ORDER BY ns, k DESC, number SETTINGS max_block_size = 1000);
-- Small chunks and output blocks.
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorter_deferred_rows ORDER BY k, number SETTINGS max_block_size = 37);
-- A limit stops the merge within an output block.
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT * FROM t_merge_sorter_deferred_rows ORDER BY k, number LIMIT 4321 SETTINGS max_block_size = 1000);
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT n, s, number FROM t_merge_sorter_deferred_rows ORDER BY s, number LIMIT 300 SETTINGS max_block_size = 1000);
-- No column of a fixed size.
SELECT count(), cityHash64(groupArray(tuple(*))) FROM (SELECT n, s, a FROM t_merge_sorter_deferred_rows ORDER BY s, n SETTINGS max_block_size = 1000);

-- `DISTINCT` with a spill merges the sorted runs keeping one row of each key.
SELECT count(), sum(cityHash64(tuple(*))) FROM (SELECT DISTINCT k % 300 AS x, toString(k % 7) AS y, if(k % 5 = 0, NULL, k % 3) AS z FROM t_merge_sorter_deferred_rows)
SETTINGS query_plan_convert_distinct_to_aggregation = 0, max_bytes_before_external_distinct = 0;
SELECT count(), sum(cityHash64(tuple(*))) FROM (SELECT DISTINCT k % 300 AS x, toString(k % 7) AS y, if(k % 5 = 0, NULL, k % 3) AS z FROM t_merge_sorter_deferred_rows)
SETTINGS query_plan_convert_distinct_to_aggregation = 0, max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0, max_block_size = 1000, max_untracked_memory = 0;

DROP TABLE t_merge_sorter_deferred_rows;
