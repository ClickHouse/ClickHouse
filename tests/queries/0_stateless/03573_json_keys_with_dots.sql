SET json_type_escape_dots_in_keys=1;

SELECT '{"a" : {"b" : 42}}'::JSON AS json1, '{"a.b" : 42}'::JSON AS json2, JSONAllPaths(json1), JSONAllPaths(json2);
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, JSONAllPaths(json);
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, json.`a%2Eb`, json.a.b;
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, json.`a%2Eb`, json.`a.b`, json.a.b;
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON(`a%2Eb` UInt8) as json, json.`a%2Eb`, toTypeName(json.`a%2Eb`);

-- Every dot of a nested key is escaped, and an empty key is left alone.
SELECT '{"x" : {"a.b.c" : 42}}'::JSON(max_dynamic_paths = 0) AS json, JSONSharedDataPaths(json);
SELECT '{"" : {"" : 42}}'::JSON(max_dynamic_paths = 0) AS json, JSONSharedDataPaths(json);

-- A `%` is escaped as `%25`, so keys that contain `%2E` or `%25` keep their spelling.
SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j, arraySort(JSONAllPaths(j));
SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j FORMAT JSONEachRow;
SELECT '{"a%2Eb":1}'::JSON AS j, JSONAllPaths(j);
SELECT '{"100%":1,"%":2,"a%2e":3}'::JSON AS j, arraySort(JSONAllPaths(j));
SELECT j.`a%252Eb`, j['a%2Eb'], j['a.b'], j['a%b'], j.`a%25b` FROM (SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j);
SELECT '{"a%b":4}'::JSON(`a%25b` UInt8) AS j, j.`a%25b`, toTypeName(j.`a%25b`);

-- Every key of length 1 to 4 over the characters `.%2E5ea` is read back unchanged, as one path without dots.
SELECT count(), countIf(JSONExtractKeys(toString(j)) != [k]), countIf(length(JSONAllPaths(j)) != 1 OR position(JSONAllPaths(j)[1], '.') > 0)
FROM
(
    SELECT k, concat('{"', k, '":"v"}')::JSON AS j
    FROM
    (
        SELECT arrayStringConcat(arrayMap(i -> substring('.%2E5ea', intDiv(number, toUInt64(pow(7, i))) % 7 + 1, 1), range(len))) AS k
        FROM numbers(2401) ARRAY JOIN [1, 2, 3, 4] AS len
        WHERE number < pow(7, len)
    )
);
