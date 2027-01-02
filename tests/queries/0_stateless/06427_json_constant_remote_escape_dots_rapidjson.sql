-- Tags: distributed, no-fasttest
-- RapidJSON is unavailable in Fast test.

SET prefer_localhost_replica = 0, serialize_query_plan = 0;
SET json_type_escape_dots_in_keys = 1;

SET allow_simdjson = 0, input_format_json_try_infer_numbers_from_strings = 0;

-- RapidJSON rounds bare wide integers. Inferred integers must remain numeric.
WITH materialize('{"n":"18446744073709551617","xs":[["-18446744073709551617"]],"i":-7}'::JSON(n UInt128, xs Array(Array(Int256)))) AS j
SELECT j.n AS v, j.xs[1][1], dynamicType(j.i), j.i
FROM remote('127.0.0.1', system.one) ORDER BY v;

-- Declared numeric alternatives accept quoted integers before the String fallback.
WITH materialize('{"n":"18446744073709551617"}'::JSON(n Variant(UInt128, String))) AS j
SELECT toString(j.n) AS v, variantType(j.n)
FROM remote('127.0.0.1', system.one) ORDER BY v;

-- The same quoting must reach leaves inside a composite alternative.
WITH materialize('{"x":["18446744073709551617",7]}'::JSON(x Variant(Tuple(UInt128, UInt8), String))) AS j
SELECT variantElement(j.x, 'Tuple(UInt128, UInt8)') AS v
FROM remote('127.0.0.1', system.one) ORDER BY v;
