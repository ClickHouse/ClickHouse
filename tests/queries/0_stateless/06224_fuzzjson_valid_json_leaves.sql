-- Tags: no-parallel, no-replicated-database: Named collection is used
-- https://github.com/ClickHouse/ClickHouse/issues/142680
-- With `malform_output` off, `fuzzJSON` writes `null`, floats and strings that need escaping as valid JSON.

DROP NAMED COLLECTION IF EXISTS 06224_json_fuzzer;
CREATE NAMED COLLECTION 06224_json_fuzzer AS json_str='{}', probability=0, random_seed=42;

SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='{"n":null}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='[1.0, -3.0, 1e2, 1.5]') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='{"v":"a\\"b"}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='{"v":"a\\nb"}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='{"v":"a\\\\b"}') LIMIT 1 FORMAT TSVRaw;
SELECT json, isValidJSON(json) FROM fuzzJSON(06224_json_fuzzer, json_str='{"v":"a/b"}') LIMIT 1 FORMAT TSVRaw;

DROP NAMED COLLECTION 06224_json_fuzzer;
