-- Tags: no-fasttest
-- no-fasttest: the last query reads with the RapidJSON parser, which the Fast test build does not include.

-- The `JSON` type rejected an object with an escape sequence that JSON does not allow, such as an unpaired UTF-16 surrogate
-- (`\udf1e`), even with `input_format_json_throw_on_bad_escape_sequence = 0`. The sequence is now kept as text, as the setting
-- describes for bad escape sequences.
SET input_format_json_throw_on_bad_escape_sequence = 0;

-- An unpaired low or high surrogate, a high surrogate followed by another escape, a lone surrogate before a valid pair,
-- an unknown escape, a short `\u` escape, and a valid pair, which stays as it is.
DROP TABLE IF EXISTS inputs;
CREATE TABLE inputs (n UInt8, s String) ENGINE = Memory;
INSERT INTO inputs VALUES
    (1, '{"a":"x\\udf1ey"}'), (2, '{"a":"x\\ud83c"}'), (3, '{"a":"\\ud83c\\u0041"}'), (4, '{"a":"\\udf1e\\ud83c"}'),
    (5, '{"a":"\\ud83c\\ud83d\\ude00"}'), (6, '{"a":"\\q"}'), (7, '{"a":"\\u12"}'), (8, '{"a":"\\ud83d\\ude00"}');

SELECT s, s::JSON AS j, j.a::String FROM inputs ORDER BY n FORMAT TSVRaw;
SELECT j.a::String FROM (SELECT n, s::JSON AS j FROM inputs) ORDER BY n SETTINGS allow_simdjson = 0 FORMAT TSVRaw;

-- Keys, a typed path, and the `JSONEachRow` and `JSONAsObject` formats.
SELECT '{"k\\udf1e":"v","m\\ud83d\\ude00":"w"}'::JSON FORMAT TSVRaw;
SELECT '{"a":"\\udf1e"}'::JSON(a String) AS j, j.a FORMAT TSVRaw;
SELECT j.a::String FROM format(JSONEachRow, 'j JSON', '{"j":{"a":"\\udf1e"}}') FORMAT TSVRaw;
SELECT json.a::String FROM format(JSONAsObject, '{"a":"\\udf1e"}') FORMAT TSVRaw;

-- With the default setting the object is still rejected, and so is an object that is invalid for another reason.
SELECT '{"a":"\\udf1e"}'::JSON SETTINGS input_format_json_throw_on_bad_escape_sequence = 1; -- { serverError INCORRECT_DATA }
SELECT '{"a":"\\udf1e"'::JSON; -- { serverError INCORRECT_DATA }
SELECT '{"a":"\\udf1e" "b":"c"}'::JSON; -- { serverError INCORRECT_DATA }

DROP TABLE inputs;
