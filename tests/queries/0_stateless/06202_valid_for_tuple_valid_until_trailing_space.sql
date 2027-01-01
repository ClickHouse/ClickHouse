-- Tags: no-parallel
-- Tag no-parallel: the accepted cases create globally named users; the flaky check runs copies of the
--   same test at the same time, where a fixed user name collides (ACCESS_ENTITY_ALREADY_EXISTS).

-- `VALID FOR` accepts an interval (docs/reference/statements/create/user.mdx, "VALID FOR Clause").
-- A sum of intervals of different kinds has no single interval type, so such an expression folds into
-- a tuple of intervals; a tuple is therefore an interval expression only when it is not empty and
-- every element of it is an interval. The two degenerate tuple forms below must be rejected instead
-- of being resolved as `plus(DateTime64, ...)`, which would silently set some other lifetime.
-- `VALID UNTIL` requires the deadline string to be consumed in full, trailing spaces excepted, so
-- insignificant trailing whitespace does not change the deadline.

-- Pinned because the randomizer picks the session time zone: it is the time zone in which the
-- `VALID FOR` deadline is computed and in which `system.users.valid_until` is rendered.
SET session_timezone = 'UTC';

DROP USER IF EXISTS user_06202_valid_for, user_06202_ts, user_06202_utc;

-- An empty tuple is not an interval expression.
CREATE USER user_06202_valid_for VALID FOR tuple(); -- { serverError BAD_ARGUMENTS }

-- Neither is a tuple that mixes an interval with a plain number.
CREATE USER user_06202_valid_for VALID FOR (INTERVAL 1 DAY, 1); -- { serverError BAD_ARGUMENTS }

-- Neither of the rejected statements created a user.
SELECT count() FROM system.users WHERE name = 'user_06202_valid_for';

-- A non-empty tuple of intervals is accepted: `INTERVAL 1 HOUR + INTERVAL 30 MINUTE` folds into
-- Tuple(IntervalHour, IntervalMinute). Every `VALID FOR` clause of one statement resolves against a
-- single reference time, and both of these kinds advance the deadline by a fixed number of elapsed
-- seconds, so this spelling and the equivalent single interval denote one and the same deadline. (A
-- calendar kind such as DAY is deliberately not used here: a calendar day is not 24 elapsed hours
-- across a daylight saving transition, so `INTERVAL 1 DAY + INTERVAL 12 HOUR` and `INTERVAL 36 HOUR`
-- legitimately differ on such a day.)
CREATE USER user_06202_valid_for
    IDENTIFIED WITH plaintext_password BY 'a' VALID FOR INTERVAL 1 HOUR + INTERVAL 30 MINUTE,
                    plaintext_password BY 'b' VALID FOR INTERVAL 90 MINUTE;
SELECT length(valid_until) = 2 AND valid_until[1] = valid_until[2]
FROM system.users WHERE name = 'user_06202_valid_for';
DROP USER user_06202_valid_for;

-- A trailing space after an all-digit deadline is insignificant. The datetime parser stops at the
-- space, which is then skipped instead of being reported as a trailing character, so the deadline is
-- the instant the digits spell: 1800000000 is 2027-01-15 08:00:00 UTC, the same deadline the
-- recommended spelling with an explicit time zone gives.
CREATE USER user_06202_ts VALID UNTIL '1800000000 ';
CREATE USER user_06202_utc VALID UNTIL '2027-01-15 08:00:00 UTC';
SELECT count(), uniqExact(valid_until[1]), toUInt32(max(valid_until[1]))
FROM system.users WHERE name IN ('user_06202_ts', 'user_06202_utc');

DROP USER user_06202_ts, user_06202_utc;
