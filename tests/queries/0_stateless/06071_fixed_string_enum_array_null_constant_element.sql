-- A NULL element of a constant array of a long `FixedString` compared with an array of `Enum`
-- must not be validated as an `Enum` element name.
SET validate_enum_literals_in_operators = 1;

SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [CAST(NULL AS Nullable(FixedString(65)))];
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [CAST(NULL AS Nullable(FixedString(63)))];
SELECT isNotDistinctFrom([materialize(CAST('a' AS Enum8('a' = 1)))], [CAST(NULL AS Nullable(FixedString(65)))]);
SELECT isDistinctFrom([materialize(CAST('a' AS Enum8('a' = 1)))], [CAST(NULL AS Nullable(FixedString(65)))]);
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] < [CAST(NULL AS Nullable(FixedString(65)))];
SELECT [CAST(NULL AS Nullable(FixedString(65)))] > [materialize(CAST('a' AS Enum8('a' = 1)))];

-- A NULL next to a valid name: the valid name is still compared.
SELECT [materialize(CAST('a' AS Enum8('a' = 1))), materialize(CAST('a' AS Enum8('a' = 1)))]
    = [CAST('a' AS Nullable(FixedString(65))), CAST(NULL AS Nullable(FixedString(65)))];
SELECT [materialize(CAST('a' AS Enum8('a' = 1))), materialize(CAST('a' AS Enum8('a' = 1)))]
    < [CAST('a' AS Nullable(FixedString(65))), CAST(NULL AS Nullable(FixedString(65)))];

-- A name that is not an element of the `Enum` is still rejected.
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [CAST('b' AS Nullable(FixedString(65)))]; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
