-- `arrayExists` over `Array(FixedString)` compared with an `Enum` must not be rewritten to `has`,
-- because `equals` strips the trailing zero bytes of the `FixedString` when comparing it with the `Enum` name.
DROP TABLE IF EXISTS t_fs_enum;
CREATE TABLE t_fs_enum (v Array(FixedString(2))) ENGINE = Memory;
INSERT INTO t_fs_enum VALUES (['a']), (['b']), (['c']);

SELECT count() FROM t_fs_enum WHERE arrayExists(x -> x = CAST('a' AS Enum8('a' = 1, 'b' = 2)), v) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT count() FROM t_fs_enum WHERE arrayExists(x -> x = CAST('a' AS Enum8('a' = 1, 'b' = 2)), v) SETTINGS optimize_rewrite_array_exists_to_has = 1;

DROP TABLE t_fs_enum;

-- `validate_enum_literals_in_operators` rejects an unknown `FixedString` literal compared with an `Enum`.
SELECT materialize(CAST('a' AS Enum8('a' = 1))) = toFixedString('b', 1) SETTINGS validate_enum_literals_in_operators = 1; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT toFixedString('b', 1) != materialize(CAST('a' AS Enum8('a' = 1))) SETTINGS validate_enum_literals_in_operators = 1; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT materialize(CAST('a' AS Enum8('a' = 1))) = toFixedString('b', 1) SETTINGS validate_enum_literals_in_operators = 0;
-- A known name padded with zero bytes is accepted.
SELECT materialize(CAST('a' AS Enum8('a' = 1))) = toFixedString('a', 3) SETTINGS validate_enum_literals_in_operators = 1;
SELECT materialize(CAST('a' AS Nullable(Enum8('a' = 1)))) = toFixedString('a', 2) SETTINGS validate_enum_literals_in_operators = 1;
