-- `Nullable(Array(T))` is experimental: without `allow_experimental_nullable_array_type`, no query can introduce it,
-- at any nesting level, and the error is the one the type name got before the type existed.

SET allow_experimental_nullable_array_type = 0;

SELECT CAST(NULL AS Nullable(Array(UInt8))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT []::Nullable(Array(UInt8)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST([[1]] AS Array(Nullable(Array(UInt8)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST(tuple([1]) AS Tuple(a Nullable(Array(UInt8)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toNullable([1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- `_CAST`, which the server also uses internally, can be called from a query.
SELECT _CAST(NULL, 'Nullable(Array(UInt8))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Nested types are checked even when the validation of experimental types inside nested types is off.
SELECT CAST([[1]] AS Array(Nullable(Array(UInt8)))) SETTINGS validate_experimental_and_suspicious_types_inside_nested_types = 0; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE IF EXISTS t_nullable_array_gate;
CREATE TABLE t_nullable_array_gate (a Nullable(Array(UInt8))) ENGINE = Memory; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_nullable_array_gate (a Map(String, Nullable(Array(UInt8)))) ENGINE = Memory; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TEMPORARY TABLE t_nullable_array_gate (a Nullable(Array(UInt8))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- Columns that are not stored produce values of the type all the same.
CREATE TABLE t_nullable_array_gate (x UInt8, a Nullable(Array(UInt8)) ALIAS NULL) ENGINE = Memory; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The default of an `EPHEMERAL` column is `defaultValueOfTypeName`, which does not support the type yet.
CREATE TABLE t_nullable_array_gate (x UInt8, a Nullable(Array(UInt8)) EPHEMERAL) ENGINE = Memory; -- { serverError NOT_IMPLEMENTED }
DROP VIEW IF EXISTS v_nullable_array_gate;
CREATE VIEW v_nullable_array_gate (a Nullable(Array(UInt8))) AS SELECT NULL AS a; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

CREATE TABLE t_nullable_array_gate (x UInt8) ENGINE = Memory;
ALTER TABLE t_nullable_array_gate ADD COLUMN a Nullable(Array(UInt8)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_nullable_array_gate MODIFY COLUMN x Nullable(Array(UInt8)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
DROP TABLE t_nullable_array_gate;

SELECT * FROM format(Values, 'a Nullable(Array(UInt8))', '([1]), (NULL)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT * FROM generateRandom('a Nullable(Array(UInt8))') LIMIT 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A type read from the data is not a way in either: schema inference does not support the type yet.
SELECT * FROM format(TSVWithNamesAndTypes, 'a\nNullable(Array(UInt8))\n[1]\n'); -- { serverError NOT_IMPLEMENTED }
-- Nor does `Dynamic`, which takes the type of each value from `RowBinary`: here `Array(Nullable(Array(Nullable(UInt8))))`.
SELECT * FROM format(RowBinary, 'd Dynamic', unhex('1e231e230102010002010001')); -- { serverError NOT_IMPLEMENTED }
