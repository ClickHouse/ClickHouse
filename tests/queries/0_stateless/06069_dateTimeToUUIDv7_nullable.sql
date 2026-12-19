-- dateTimeToUUIDv7 with a Nullable argument returns NULL for a NULL row and a UUIDv7 for any other row.
-- Every DateTime here is one timestamp that no other test passes to a UUIDv7 function, so a concurrent query
-- cannot move the shared counter to a later timestamp within 10 seconds of it.

SELECT dateTimeToUUIDv7(NULL), toTypeName(dateTimeToUUIDv7(NULL));
SELECT dateTimeToUUIDv7(materialize(NULL)), toTypeName(dateTimeToUUIDv7(materialize(NULL)));
SELECT dateTimeToUUIDv7(CAST(NULL AS Nullable(DateTime))), toTypeName(dateTimeToUUIDv7(CAST(NULL AS Nullable(DateTime))));

SELECT toDateTime('2024-01-02 03:04:05', 'UTC') AS d,
    toTypeName(dateTimeToUUIDv7(toNullable(d))),
    UUIDv7ToDateTime(dateTimeToUUIDv7(toNullable(d)), 'UTC') = d,
    UUIDv7ToDateTime(dateTimeToUUIDv7(materialize(toNullable(d))), 'UTC') = d;

DROP TABLE IF EXISTS t_datetime_to_uuidv7_nullable;
CREATE TABLE t_datetime_to_uuidv7_nullable (n UInt8, d Nullable(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_datetime_to_uuidv7_nullable VALUES (0, '2024-01-02 03:04:05'), (1, NULL), (2, '2024-01-02 03:04:05'), (3, NULL);

-- The function is not executed for the NULL rows, so they do not advance the shared counter:
-- the value behind a NULL is the default UUID, not a generated one.
-- short_circuit_function_evaluation_for_nulls = 0, so that optimization cannot be what skips them.
SELECT n, u IS NULL, UUIDv7ToDateTime(u, 'UTC') = d, assumeNotNull(u) = toUUID('00000000-0000-0000-0000-000000000000')
FROM (SELECT n, d, dateTimeToUUIDv7(d) AS u FROM t_datetime_to_uuidv7_nullable)
ORDER BY n
SETTINGS short_circuit_function_evaluation_for_nulls = 0;

DROP TABLE t_datetime_to_uuidv7_nullable;
