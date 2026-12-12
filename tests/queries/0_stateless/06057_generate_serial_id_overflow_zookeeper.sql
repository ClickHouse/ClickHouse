-- Tags: zookeeper

-- A series counter must not wrap around UInt64: a call that needs more values than are left throws and keeps the counter.

SELECT generateSerialID(currentDatabase() || '_overflow', 18446744073709551610) FROM numbers(6); -- { serverError LIMIT_EXCEEDED }
SELECT generateSerialID(currentDatabase() || '_overflow') FROM numbers(5);
SELECT generateSerialID(currentDatabase() || '_overflow'); -- { serverError LIMIT_EXCEEDED }

SELECT generateSerialID(materialize(currentDatabase() || '_overflow_column'), 18446744073709551610) FROM numbers(6); -- { serverError LIMIT_EXCEEDED }
SELECT max(id) - min(id) FROM (SELECT generateSerialID(materialize(currentDatabase() || '_overflow_column')) AS id FROM numbers(5));
SELECT generateSerialID(materialize(currentDatabase() || '_overflow_column')); -- { serverError LIMIT_EXCEEDED }
-- Temporary line to make the flaky check run this test.
