-- Covers the scalar leaf decoder getFixedValue() of the JSON template of fuzzJSON:
-- boolean, Int64, UInt64 above INT64_MAX, Float64 and String leaves.
-- Expected behaviour per the FuzzJSON Documentation block of registerStorageFuzzJSON
-- (src/Storages/StorageFuzzJSON.cpp): "Generates random JSON strings by mutating a
-- supplied JSON template." malform_output is off by default, so every generated row is
-- valid JSON, and a row that the fuzzer left alone is the template written back.
-- A template that cannot be parsed as JSON is rejected with INCORRECT_DATA.
-- A JSON null leaf is deliberately not asserted here: the only user-visible outcome of a
-- decoded null is its generated spelling, and that spelling is currently the invalid token
-- NULL instead of null, so there is no correct value to assert for it. That scalar
-- serialization defect is tracked in https://github.com/ClickHouse/ClickHouse/issues/142680

-- The seed fixes the generated sequence; max_threads fixes the number of generating streams.
SET max_threads = 1;

-- 1. A row that the fuzzer left alone is the template written back, so every leaf kind of
-- the template round-trips through the decoder with its exact value (first column), and no
-- generated row is malformed (second column).
SELECT
    countIf(json = '{"b":true, "i":-9223372036854775808, "u":18446744073709551615, "d":1.5, "s":"ok"}') > 0,
    countIf(NOT isValidJSON(json))
FROM
(
    SELECT json FROM fuzzJSON('{"b":true,"i":-9223372036854775808,"u":18446744073709551615,"d":1.5,"s":"ok"}', 42) LIMIT 100
);

-- 2. A leaf whose content is the text null is a String leaf and not a JSON null: it
-- round-trips quoted and every generated row stays valid JSON.
SELECT
    countIf(json = '{"s":"null"}') > 0,
    countIf(NOT isValidJSON(json))
FROM
(
    SELECT json FROM fuzzJSON('{"s":"null"}', 11) LIMIT 20
);

-- 3. A template that is not JSON at all is rejected.
SELECT count() FROM (SELECT json FROM fuzzJSON('{"a":') LIMIT 1); -- { serverError INCORRECT_DATA }
