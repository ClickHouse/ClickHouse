SET allow_experimental_fixed_array_type = 1, optimize_functions_to_subcolumns = 1, enable_analyzer = 1;

SELECT 'types';
SELECT toTypeName([1, 2, 3, 4]::FixedArray(4, UInt8, 2));
SELECT toTypeName([1, 2, 3, 4]::FixedArray(4, UInt8, 4));
SELECT toTypeName([[1, 2], [3, 4]]::FixedArray('x' = 2, 2, UInt8, 1));
SELECT [1, 2, 3, 4]::FixedArray(4, UInt8, 3); -- { serverError BAD_ARGUMENTS }
SELECT [1, 2, 3, 4]::FixedArray(4, UInt8, 0); -- { serverError BAD_ARGUMENTS }
SELECT ['1', '2']::FixedArray(2, String, 1); -- { serverError BAD_ARGUMENTS }
SELECT [[1, 2]]::FixedArray(1, FixedArray(2, UInt8, 1)); -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS embeddings_wide;
DROP TABLE IF EXISTS embeddings_compact;
DROP TABLE IF EXISTS embeddings_memory;
CREATE TABLE embeddings_wide (id UInt32, v FixedArray(16, Float32, 4), m FixedArray(4, 2, UInt16, 2)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 100;
CREATE TABLE embeddings_compact AS embeddings_wide ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '1G', index_granularity = 100;
CREATE TABLE embeddings_memory AS embeddings_wide ENGINE = Memory;
INSERT INTO embeddings_wide SELECT number, arrayMap(x -> number * 100 + x, range(16)), arrayMap(x -> [x, number], range(4)) FROM numbers(1000);
INSERT INTO embeddings_wide SELECT number + 1000, arrayMap(x -> number * 100 + x, range(16)), arrayMap(x -> [x, number], range(4)) FROM numbers(1000);
OPTIMIZE TABLE embeddings_wide FINAL;
INSERT INTO embeddings_compact SELECT * FROM embeddings_wide;
INSERT INTO embeddings_memory SELECT * FROM embeddings_wide;

SELECT 'files';
SELECT arraySort(groupUniqArrayArray(arrayFilter(x -> x LIKE '%stride%', substreams))) FROM system.parts_columns WHERE database = currentDatabase() AND table = 'embeddings_wide' AND active AND column = 'v';

SELECT 'values';
SELECT v, m FROM embeddings_wide WHERE id = 1234;
SELECT v, m FROM embeddings_compact WHERE id = 1234;
SELECT v, m FROM embeddings_memory WHERE id = 1234;
SELECT v.stride1, v.stride4, m.stride2, toTypeName(v.stride1), toTypeName(m.stride2) FROM embeddings_wide WHERE id = 1234;
SELECT v.stride1, v.stride4, m.stride2, v FROM embeddings_compact WHERE id = 1234;
SELECT v.stride1, v.stride4, m.stride2 FROM embeddings_memory WHERE id = 1234;
SELECT sum(cityHash64(id, v, m)) = (SELECT sum(cityHash64(id, v, m)) FROM embeddings_compact) FROM embeddings_wide;
SELECT sum(cityHash64(id, v, m)) = (SELECT sum(cityHash64(id, v, m)) FROM embeddings_memory) FROM embeddings_wide;

SELECT 'a part of the elements';
SELECT arraySlice(v, 1, 6) AS s, toTypeName(s) FROM embeddings_wide WHERE id = 1234;
SELECT arraySlice(v, 3, 2), arraySlice(v, 1, 16), arraySlice(v, -2, 2), arraySlice(v, 15, 10), arraySlice(m, 1, 2) FROM embeddings_wide WHERE id = 1234;
SELECT arraySlice(v, 3, 2), arraySlice(v, 1, 16), arraySlice(v, -2, 2), arraySlice(v, 15, 10), arraySlice(m, 1, 2) FROM embeddings_wide WHERE id = 1234 SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id FROM embeddings_wide ORDER BY L2Distance(arraySlice(v, 1, 4), [23400., 23401, 23402, 23403]), id LIMIT 1;
SELECT arraySort(arrayDistinct(extractAll(arrayStringConcat(groupArray(explain), '\n'), 'v\\.stride\\d'))) FROM (EXPLAIN QUERY TREE SELECT sum(arraySum(arraySlice(v, 1, 6))) FROM embeddings_wide);

DROP TABLE embeddings_wide;
DROP TABLE embeddings_compact;
DROP TABLE embeddings_memory;
