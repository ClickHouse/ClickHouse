-- https://github.com/ClickHouse/ClickHouse/issues/143456
-- With `malform_output` off, `fuzzJSON` writes the object keys as valid JSON too, also with control characters.

SELECT json, isValidJSON(json) FROM fuzzJSON('{"a\\u0000b":1}', 0) LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON('{"a\\u0001b":1}', 0) LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON('{"a\\"b/c":1}', 0) LIMIT 1 FORMAT TSVRaw;
