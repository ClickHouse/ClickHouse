-- A typed `NULL` constant of `Nullable(FixedString)` compared null-safely with a nullable `Enum` is decided by the
-- NULLs alone: the default bytes under the `NULL` are not an enum name to validate.
SET validate_enum_literals_in_operators = 1;

SELECT isNotDistinctFrom(materialize(CAST('a' AS Nullable(Enum8('a' = 1)))), CAST(NULL AS Nullable(FixedString(2))));
SELECT isDistinctFrom(materialize(CAST('a' AS Nullable(Enum8('a' = 1)))), CAST(NULL AS Nullable(FixedString(2))));
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(FixedString(2))), materialize(CAST('a' AS Nullable(Enum8('a' = 1)))));
SELECT isNotDistinctFrom(materialize(CAST(NULL AS Nullable(Enum8('a' = 1)))), CAST(NULL AS Nullable(FixedString(2))));
SELECT isDistinctFrom(materialize(CAST(NULL AS Nullable(Enum8('a' = 1)))), CAST(NULL AS Nullable(FixedString(2))));
SELECT x, isNotDistinctFrom(x, CAST(NULL AS Nullable(FixedString(2)))), isDistinctFrom(x, CAST(NULL AS Nullable(FixedString(2))))
FROM (SELECT arrayJoin([CAST('a' AS Nullable(Enum8('a' = 1))), NULL]) AS x) ORDER BY x;

-- A name that is not an element of the `Enum` is still rejected.
SELECT isNotDistinctFrom(materialize(CAST('a' AS Nullable(Enum8('a' = 1)))), CAST('b' AS Nullable(FixedString(2)))); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
