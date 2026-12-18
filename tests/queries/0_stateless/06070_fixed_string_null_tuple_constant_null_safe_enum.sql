-- A typed `NULL` tuple constant with a `FixedString` element compared null-safely with a nullable tuple of an `Enum`
-- is decided by the NULLs alone: the default bytes under the `NULL` are not an enum name to validate.
SET validate_enum_literals_in_operators = 1;

SELECT isNotDistinctFrom(materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1))))), CAST(NULL AS Nullable(Tuple(FixedString(2)))));
SELECT isDistinctFrom(materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1))))), CAST(NULL AS Nullable(Tuple(FixedString(2)))));
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(Tuple(FixedString(2)))), materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1))))));
SELECT x, isNotDistinctFrom(x, CAST(NULL AS Nullable(Tuple(FixedString(2))))), isDistinctFrom(x, CAST(NULL AS Nullable(Tuple(FixedString(2)))))
FROM (SELECT arrayJoin([CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1)))), NULL]) AS x) ORDER BY x;

-- A non-NULL tuple constant is still compared element by element.
SELECT isNotDistinctFrom(materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1))))), CAST(tuple('a') AS Nullable(Tuple(FixedString(2)))));
SELECT isNotDistinctFrom(materialize(CAST(tuple('a') AS Nullable(Tuple(Enum8('a' = 1))))), CAST(tuple('b') AS Nullable(Tuple(FixedString(2))))); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
