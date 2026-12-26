SET json_type_escape_dots_in_keys=1;

SELECT '{"a" : {"b" : 42}}'::JSON AS json1, '{"a.b" : 42}'::JSON AS json2, JSONAllPaths(json1), JSONAllPaths(json2);
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, JSONAllPaths(json);
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, json.`a%2Eb`, json.a.b;
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON AS json, json.`a%2Eb`, json.`a.b`, json.a.b;
SELECT '{"a.b" : 42, "a" : {"b" : "Hello World!"}}'::JSON(`a%2Eb` UInt8) as json, json.`a%2Eb`, toTypeName(json.`a%2Eb`);

-- Every dot of a nested key is escaped, and an empty key is left alone.
SELECT '{"x" : {"a.b.c" : 42}}'::JSON(max_dynamic_paths = 0) AS json, JSONSharedDataPaths(json);
SELECT '{"" : {"" : 42}}'::JSON(max_dynamic_paths = 0) AS json, JSONSharedDataPaths(json);

-- A `%` that starts `%2E` or `%25` is escaped as `%25`, so keys that contain them keep their spelling. Other `%` are kept.
SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j, arraySort(JSONAllPaths(j));
SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j FORMAT JSONEachRow;
SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j FORMAT PrettyCompactMonoBlock;
SELECT '{"a%2Eb":1}'::JSON AS j, JSONAllPaths(j);
SELECT '{"100%":1,"%":2,"a%2e":3,"a%20b":4}'::JSON AS j, arraySort(JSONAllPaths(j));
SELECT j.`a%252Eb`, j['a%2Eb'], j['a.b'], j['a%b'], j.`a%b`, j['a%25b'], j.`a%2525b` FROM (SELECT '{"a.b":1,"a%2Eb":2,"a%25b":3,"a%b":4}'::JSON AS j);
SELECT '{"a%b":4,"a%20b":5,"a%25b":3}'::JSON(`a%b` UInt8, `a%20b` UInt8, `a%2525b` UInt8) AS j, j.`a%b`, j.`a%20b`, j.`a%2525b`, toTypeName(j.`a%20b`);

-- Every key of length 1 to 4 over the characters `.%2E5ea` is read back unchanged, as one path without dots,
-- and a key without `.`, `%2E` and `%25` is its own path.
SELECT count(), countIf(JSONExtractKeys(toString(j)) != [k]), countIf(length(JSONAllPaths(j)) != 1 OR position(JSONAllPaths(j)[1], '.') > 0),
    countIf(NOT match(k, '[.]|%2E|%25') AND JSONAllPaths(j)[1] != k)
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
