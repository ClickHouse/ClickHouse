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

-- An element of a constant array is not validated as an `Enum` name, whether it is gathered (a short
-- `FixedString`) or compared as a constant (a long one): a name that is not an element is not equal.
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [CAST('b' AS Nullable(FixedString(65)))];
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [CAST('b' AS Nullable(FixedString(2)))];
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [toFixedString('b', 65)];
SELECT [materialize(CAST('a' AS Enum8('a' = 1)))] = [toFixedString('b', 2)];

-- A NULL `Nullable` tuple nested in a non-NULL element of a constant array.
WITH
    tuple(materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1)))))) AS l,
    tuple(CAST(NULL AS Nullable(Tuple(FixedString(65))))) AS r
SELECT [l] < [r], [l] = [r], isNotDistinctFrom([l], [r]), isDistinctFrom([l], [r]);
