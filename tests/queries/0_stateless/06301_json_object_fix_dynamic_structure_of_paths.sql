SET mutations_sync = 1;
DROP TABLE IF EXISTS test;
CREATE TABLE test (id UInt64, json JSON, typed JSON(a Dynamic)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000000, index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO test SELECT number, '{"a" : 42}', '{"a" : 42}' FROM numbers(32768);
-- DELETE makes the blocks of the mutation smaller than a granule, so the Compact part writer buffers them,
-- and the path `a` changes its type in the second block of the first granule.
ALTER TABLE test UPDATE json = '{"a" : [1, 2, 3]}', typed = '{"a" : [1, 2, 3]}' WHERE id >= 8192, DELETE WHERE id % 2 = 1;
SELECT dynamicType(json.a), dynamicType(typed.a), count() FROM test GROUP BY ALL ORDER BY ALL;
DROP TABLE test;
