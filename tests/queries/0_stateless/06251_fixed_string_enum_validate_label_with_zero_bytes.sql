-- `validate_enum_literals_in_operators` accepts a `FixedString` constant whose exact bytes are an `Enum` name, including
-- a name that ends in zero bytes, or whose bytes without the trailing zeros are a name; it rejects others.
-- The comparison itself removes the trailing zero bytes of the `FixedString`, so `a\0` does not equal the name `a\0`.
SELECT materialize(CAST('a\0' AS Enum8('a\0' = 1, 'b' = 2))) = toFixedString('a\0', 2) SETTINGS validate_enum_literals_in_operators = 1;
SELECT materialize(CAST('b' AS Enum8('a\0' = 1, 'b' = 2))) = toFixedString('b', 2) SETTINGS validate_enum_literals_in_operators = 1;
SELECT materialize(CAST('b' AS Enum8('a\0' = 1, 'b' = 2))) = toFixedString('c', 2) SETTINGS validate_enum_literals_in_operators = 1; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT materialize(CAST('b' AS Enum16('a\0' = 1, 'b' = 2))) != toFixedString('a\0', 2) SETTINGS validate_enum_literals_in_operators = 1;
