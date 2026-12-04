-- arrayExists(x -> x = c, arr) must not be rewritten to has(arr, c) when Dynamic or Variant is involved:
-- equals compares the value they hold, while has also compares its type.

SET allow_suspicious_variant_types = 1;

-- Enum8 in a Dynamic needle against a FixedString element
DROP TABLE IF EXISTS t_array_exists_dynamic;
CREATE TABLE t_array_exists_dynamic (v Array(FixedString(2))) ENGINE = Memory;
INSERT INTO t_array_exists_dynamic VALUES (['a']);

SELECT count() FROM t_array_exists_dynamic WHERE arrayExists(x -> x = CAST(CAST('a' AS Enum8('a' = 1, 'b' = 2)) AS Dynamic), v) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT count() FROM t_array_exists_dynamic WHERE arrayExists(x -> x = CAST(CAST('a' AS Enum8('a' = 1, 'b' = 2)) AS Dynamic), v) SETTINGS optimize_rewrite_array_exists_to_has = 1;
SELECT count() FROM t_array_exists_dynamic WHERE arrayExists(x -> CAST(CAST('a' AS Enum8('a' = 1, 'b' = 2)) AS Dynamic) = x, v) SETTINGS optimize_rewrite_array_exists_to_has = 1;

DROP TABLE t_array_exists_dynamic;

-- Dynamic needle
SELECT arrayExists(x -> x = 1::UInt8::Dynamic, materialize([1::UInt64])) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = 1::UInt8::Dynamic, materialize([1::UInt64])) SETTINGS optimize_rewrite_array_exists_to_has = 1;

-- Dynamic element
SELECT arrayExists(x -> x = 1::UInt8, materialize([1::UInt64]::Array(Dynamic))) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = 1::UInt8, materialize([1::UInt64]::Array(Dynamic))) SETTINGS optimize_rewrite_array_exists_to_has = 1;

-- Dynamic nested in a tuple needle
SELECT arrayExists(x -> x = tuple(1::UInt8::Dynamic), materialize([tuple(1::UInt64)])) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = tuple(1::UInt8::Dynamic), materialize([tuple(1::UInt64)])) SETTINGS optimize_rewrite_array_exists_to_has = 1;

-- Variant needle and element holding different alternatives
SELECT arrayExists(x -> x = 1::Int8::Variant(Int8, UInt64), materialize([1::UInt64::Variant(Int8, UInt64)])) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = 1::Int8::Variant(Int8, UInt64), materialize([1::UInt64::Variant(Int8, UInt64)])) SETTINGS optimize_rewrite_array_exists_to_has = 1;

-- JSON path subcolumn, which is Array(Dynamic)
SELECT arrayExists(x -> x = 1::UInt8, materialize(['{"a":1}'::JSON]).a) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = 1::UInt8, materialize(['{"a":1}'::JSON]).a) SETTINGS optimize_rewrite_array_exists_to_has = 1;

-- A value that is not there still does not match
SELECT arrayExists(x -> x = 2::UInt8::Dynamic, materialize([1::UInt64])) SETTINGS optimize_rewrite_array_exists_to_has = 1;
SELECT arrayExists(x -> x = 2::UInt8, materialize([1::UInt64]::Array(Dynamic))) SETTINGS optimize_rewrite_array_exists_to_has = 1;
