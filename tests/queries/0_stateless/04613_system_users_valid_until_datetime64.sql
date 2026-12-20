-- Tags: no-parallel
-- Creates a user with a server-global name, so it cannot run in parallel with itself.

-- `system.users.valid_until` is a `DateTime64`, so it reports the same deadline the
-- authentication check enforces even beyond the `DateTime` (year 2106) ceiling,
-- instead of clamping it.

DROP USER IF EXISTS user_04613_valid_until;

CREATE USER user_04613_valid_until IDENTIFIED WITH no_password VALID UNTIL '9999-12-31 09:59:59 UTC';
SELECT toTypeName(valid_until), toYear(valid_until[1]), toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';

-- A huge year interval saturates within year 9999 (`addYears` clamps the year and keeps the
-- current month/day/time, so the exact instant depends on the current date).
ALTER USER user_04613_valid_until VALID FOR INTERVAL 1000000 YEAR;
SELECT toYear(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';

-- A huge second interval saturates numerically at the `DateTime64` ceiling and is then clamped to
-- the same bound, reported exactly.
ALTER USER user_04613_valid_until VALID FOR INTERVAL 1000000000000 SECOND;
SELECT toYear(valid_until[1]), toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';

-- "No expiration" is still reported as zero.
ALTER USER user_04613_valid_until VALID UNTIL 'infinity';
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';

-- A deadline beyond the supported range resolves exactly to the range bound; huge terms that cancel out within it are rejected.
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 SECOND;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 MINUTE;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 HOUR;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 307445734561825861 MINUTE;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 4611686018427387904 WEEK;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 6148914691236517206 QUARTER;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 DAY;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 MINUTE + INTERVAL 1 DAY;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL -9223372036854775807 MINUTE;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL -307445734561825860 MINUTE;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 SECOND + INTERVAL -9223372036854775807 HOUR;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 9223372036854775807 SECOND + INTERVAL -2562047788015215 HOUR; -- { serverError BAD_ARGUMENTS }
ALTER USER user_04613_valid_until VALID FOR INTERVAL 316224000001 SECOND + INTERVAL -1 HOUR;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL -316224000001 SECOND + INTERVAL 1 HOUR;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 10001 YEAR;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 100000 MONTH;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 8100 YEAR + INTERVAL -1 DAY;
SELECT toUnixTimestamp64Second(valid_until[1]) FROM system.users WHERE name = 'user_04613_valid_until';
ALTER USER user_04613_valid_until VALID FOR INTERVAL 10001 YEAR + INTERVAL -120012 MONTH; -- { serverError BAD_ARGUMENTS }
ALTER USER user_04613_valid_until VALID FOR INTERVAL -3000 YEAR + INTERVAL 35988 MONTH; -- { serverError BAD_ARGUMENTS }
ALTER USER user_04613_valid_until VALID FOR INTERVAL 8000 YEAR + INTERVAL -95988 MONTH; -- { serverError BAD_ARGUMENTS }
ALTER USER user_04613_valid_until VALID FOR INTERVAL -1000 YEAR + INTERVAL 12000 MONTH;
SELECT abs(toUnixTimestamp64Second(valid_until[1]) - toUnixTimestamp(now())) < 2 * 86400 FROM system.users WHERE name = 'user_04613_valid_until';

DROP USER user_04613_valid_until;
