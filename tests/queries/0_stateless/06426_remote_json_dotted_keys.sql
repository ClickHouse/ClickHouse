SET json_type_escape_dots_in_keys = 1;
SET prefer_localhost_replica = 0;

DROP TABLE IF EXISTS t_json_dots_shard;
CREATE TABLE t_json_dots_shard (id UInt8, j JSON) ENGINE = Memory;
INSERT INTO t_json_dots_shard VALUES
    (1, '{"a.b":1,"c":{"d":2}}'),
    (2, '{"a%2Eb":3,"a%25b":4}');

SELECT id, toString(j), arraySort(JSONAllPaths(j))
FROM (SELECT id, j FROM remote('127.0.0.1', currentDatabase(), t_json_dots_shard))
ORDER BY id
SETTINGS output_format_native_write_json_as_string = 1;

SELECT id, toString(j), arraySort(JSONAllPaths(j))
FROM (SELECT id, j FROM remote('127.0.0.1', currentDatabase(), t_json_dots_shard))
ORDER BY id
SETTINGS output_format_native_write_json_as_string = 0;

DROP TABLE t_json_dots_shard;
