-- With type_json_skip_duplicated_paths = 1 the first value of a duplicated path is kept, also when the path is stored in shared data.
SET type_json_skip_duplicated_paths = 1;

-- Paths of shared data are sorted, and whether equal paths change places depends on the number of paths.
SELECT count(), countIf(CAST(s AS JSON).`a.b`::Int64 = 1), countIf(CAST(s AS JSON(max_dynamic_paths = 1)).`a.b`::Int64 = 1)
FROM (SELECT '{"x":0,"a.b":1' || arrayStringConcat(arrayMap(i -> ',"k' || toString(i) || '":0', range(number))) || ',"a":{"b":2}}' AS s FROM numbers(100));

-- The same key repeated in one object.
SELECT count(), countIf(CAST(s AS JSON).a::Int64 = 1), countIf(CAST(s AS JSON(max_dynamic_paths = 0)).a::Int64 = 1)
FROM (SELECT '{"a":1' || arrayStringConcat(arrayMap(i -> ',"k' || toString(i) || '":0', range(number))) || ',"a":2}' AS s FROM numbers(100))
SETTINGS type_json_skip_duplicate_key_detection = 1;
