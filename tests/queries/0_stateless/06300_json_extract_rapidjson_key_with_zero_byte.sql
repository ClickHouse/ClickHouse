-- Tags: no-fasttest
-- no-fasttest: the rapidjson parser is not in the fast test build.

-- A key with a zero byte must match only the same key, with both JSON parsers.
SELECT
    JSONExtractInt('{"a":1,"a\\u0000b":2}', 'a\0b'),
    JSONHas('{"a":1}', 'a\0b'),
    JSONExtractInt('{"a":{"b":7}}', 'a', 'b'),
    JSONExtractString('{"":"empty"}', ''),
    JSONHas('{"a":1}', 'b')
SETTINGS allow_simdjson = 0;

SELECT
    JSONExtractInt('{"a":1,"a\\u0000b":2}', 'a\0b'),
    JSONHas('{"a":1}', 'a\0b'),
    JSONExtractInt('{"a":{"b":7}}', 'a', 'b'),
    JSONExtractString('{"":"empty"}', ''),
    JSONHas('{"a":1}', 'b')
SETTINGS allow_simdjson = 1;
