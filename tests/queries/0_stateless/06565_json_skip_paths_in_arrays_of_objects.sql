-- SKIP and SKIP REGEXP rules of the JSON type apply to the fields of objects inside arrays.

SELECT 'dynamic path', j, dynamicType(j.arr) FROM (SELECT '{"arr":[{"skip":1,"hidden":2,"keep":3}]}'::JSON(SKIP arr.skip, SKIP REGEXP '^arr[.]hidden$') AS j);
SELECT 'shared data', j, dynamicType(j.arr) FROM (SELECT '{"arr":[{"skip":1,"hidden":2,"keep":3}]}'::JSON(max_dynamic_paths = 0, SKIP arr.skip, SKIP REGEXP '^arr[.]hidden$') AS j);
SELECT 'shared variant', j, dynamicType(j.arr) FROM (SELECT '{"arr":[{"skip":1,"hidden":2,"keep":3}]}'::JSON(max_dynamic_types = 0, SKIP arr.skip, SKIP REGEXP '^arr[.]hidden$') AS j);
SELECT 'plain object', '{"arr":{"skip":1,"hidden":2,"keep":3}}'::JSON(SKIP arr.skip, SKIP REGEXP '^arr[.]hidden$');

SELECT 'array of arrays', '{"a":[[{"b":1,"c":2}],[{"b":3},{"c":4}]]}'::JSON(SKIP a.b);
SELECT 'array in array of objects', '{"a":[{"b":[{"c":1,"d":2}],"c":3}]}'::JSON(SKIP a.b.c);
SELECT 'array in array of objects, shared data', '{"a":[{"b":[{"c":1,"d":2}],"c":3}]}'::JSON(max_dynamic_paths = 0, SKIP a.b.c);
SELECT 'several levels', '{"x":{"a":[{"y":{"b":[[{"z":{"c":1,"d":2}}]]}}]}}'::JSON(SKIP x.a.y.b.z.c);
SELECT 'mixed array', '{"a":[1,"s",{"b":1,"c":2},[{"b":3,"c":4}]]}'::JSON(SKIP a.b);
SELECT 'whole nested object', '{"a":[{"b":{"x":1,"y":[{"z":2}]},"bc":3}]}'::JSON(SKIP a.b);
SELECT 'nothing left in the object', '{"a":[{"b":1},{"b":2,"c":3},null]}'::JSON(SKIP a.b);
SELECT 'paths start at the root object', '{"a":[{"b":1,"c":2}],"b":3}'::JSON(SKIP b, SKIP REGEXP '^c');
SELECT 'several rows', arrayJoin(['{"a":[{"b":1,"c":2}],"d":[{"b":1}]}', '{"a":[{"b":3}]}', '{"a":[{"b":5,"c":"x"}]}'])::JSON(SKIP a.b);

SELECT 'partial match', '{"a":[{"secret_key":1,"c":2}]}'::JSON(SKIP REGEXP 'secret') SETTINGS type_json_use_partial_match_to_skip_paths_by_regexp = 1;
SELECT 'full match', '{"a":[{"secret_key":1,"c":2}]}'::JSON(SKIP REGEXP 'secret') SETTINGS type_json_use_partial_match_to_skip_paths_by_regexp = 0;
SELECT 'escaped dots', '{"a.b":[{"c.d":1,"c":{"d":2}}]}'::JSON(SKIP `a%2Eb`.`c%2Ed`) SETTINGS json_type_escape_dots_in_keys = 1;

SELECT 'JSON to JSON', '{"a":[{"b":1,"c":2}],"d":[{"b":3}]}'::JSON::JSON(SKIP a.b) SETTINGS json_use_optimized_type_conversion = 1;
SELECT 'JSON to JSON', '{"a":[{"b":1,"c":2}],"d":[{"b":3}]}'::JSON::JSON(SKIP a.b) SETTINGS json_use_optimized_type_conversion = 0;
SELECT 'JSON to JSON, nested array', '{"a":[{"x":[{"b":1,"c":2}]}]}'::JSON::JSON(SKIP REGEXP '[.]b$') SETTINGS json_use_optimized_type_conversion = 1;
SELECT 'JSON to JSON, shared data', '{"a":[{"b":1,"c":2}]}'::JSON(max_dynamic_paths = 0)::JSON(max_dynamic_paths = 0, SKIP a.b) SETTINGS json_use_optimized_type_conversion = 1;
SELECT 'JSON to JSON, shared variant', '{"a":[{"b":1,"c":2}]}'::JSON(max_dynamic_types = 0)::JSON(max_dynamic_types = 0, SKIP a.b) SETTINGS json_use_optimized_type_conversion = 1;

DROP TABLE IF EXISTS t_json_skip_in_arrays;
CREATE TABLE t_json_skip_in_arrays (id UInt32, j JSON(SKIP arr.skip)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_skip_in_arrays VALUES (1, '{"arr":[{"skip":1,"keep":2,"other":3}]}');
INSERT INTO t_json_skip_in_arrays VALUES (2, '{"arr":[{"skip":4},{"keep":5}]}');
OPTIMIZE TABLE t_json_skip_in_arrays FINAL;
SELECT 'table', j, j.arr[].skip, j.arr[].keep FROM t_json_skip_in_arrays ORDER BY id;
ALTER TABLE t_json_skip_in_arrays MODIFY COLUMN j JSON(SKIP arr.skip, SKIP arr.other) SETTINGS mutations_sync = 2;
SELECT 'altered table', j FROM t_json_skip_in_arrays ORDER BY id;
DROP TABLE t_json_skip_in_arrays;
