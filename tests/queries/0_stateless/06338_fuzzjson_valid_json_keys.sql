-- Tags: no-parallel, no-replicated-database: Named collection is used
-- https://github.com/ClickHouse/ClickHouse/issues/143456
-- With `malform_output` off, `fuzzJSON` writes the object keys as valid JSON too, also with control characters.

DROP NAMED COLLECTION IF EXISTS 06338_json_fuzzer;
CREATE NAMED COLLECTION 06338_json_fuzzer AS json_str='{}', probability=0, random_seed=42;

SELECT json, isValidJSON(json) FROM fuzzJSON(06338_json_fuzzer, json_str='{"a\\u0000b":1}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06338_json_fuzzer, json_str='{"a\\u0001b":1}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06338_json_fuzzer, json_str='{"a\\"b/c":1}') LIMIT 1 FORMAT TSVRaw;

DROP NAMED COLLECTION 06338_json_fuzzer;
