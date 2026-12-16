-- A `Date` or `Date32` element of a literal set of `IN` converted to `DateTime` keeps its exact timestamp, which can be
-- out of the range of `DateTime`. Then it is not a member, like a scalar, and not a timestamp wrapped modulo 2^32,
-- which would match another value: 2149-06-06 wraps to 2013-04-29 17:31:44, 2299-12-31 to 2027-10-17 11:03:28,
-- and 1900-01-01 to 2036-02-07 06:28:16.

SET allow_experimental_fixed_array_type = 1;

SELECT toDateTime('2013-04-29 17:31:44', 'UTC') IN (toDate('2149-06-06'));

WITH [toDateTime('2013-04-29 17:31:44', 'UTC')] AS a
SELECT a IN ([toDate('2149-06-06')]), a = [toDate('2149-06-06')];

WITH [toDateTime('2013-04-29 17:31:44', 'UTC')]::FixedArray(1, DateTime('UTC')) AS a
SELECT a IN ([toDate('2149-06-06')]);

WITH tuple([toDateTime('2013-04-29 17:31:44', 'UTC')]) AS a
SELECT a IN [tuple([toDate('2149-06-06')])];

WITH map(1, toDateTime('2013-04-29 17:31:44', 'UTC')) AS a
SELECT a IN [map(1, toDate('2149-06-06'))];

WITH [toDateTime('2027-10-17 11:03:28', 'UTC')] AS a
SELECT a IN ([toDate32('2299-12-31')]);

WITH [toDateTime('2036-02-07 06:28:16', 'UTC')] AS a
SELECT a IN ([toDate32('1900-01-01')]);

-- The dates in the range of `DateTime` are members.
WITH [toDateTime('2026-01-01 00:00:00', 'UTC')] AS a
SELECT a IN ([toDate('2026-01-01')]), a IN ([toDate32('2026-01-01')]);

WITH [toDateTime('2026-01-01 00:00:00', 'UTC')]::FixedArray(1, DateTime('UTC')) AS a
SELECT a IN ([toDate('2026-01-01')]);
