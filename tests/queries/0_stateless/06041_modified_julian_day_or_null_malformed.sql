-- toModifiedJulianDayOrNull() is the only SQL entry point into
-- GregorianDate::tryInit(ReadBuffer &), the non-throwing date parser: it must return
-- NULL for every input that is not a well formed, in-range YYYY-MM-DD date, and the
-- Modified Julian Day number for one that is.
-- Contract: docs/reference/functions/regular-functions/date-time-functions.mdx,
-- toModifiedJulianDayOrNull ("Returns the modified Julian day number for valid date,
-- otherwise null") and toModifiedJulianDay ("supports date from 0000-01-01 to
-- 9999-12-31 ... if the argument cannot be parsed as a date, or the date is invalid").
-- The last row is a valid date, so an implementation that answered NULL for
-- everything would not pass either.

SELECT
    n,
    s,
    toModifiedJulianDayOrNull(s) AS mjd
FROM values(
    'n UInt8, s String',
    -- the input ends in the middle of the date
    (1, '1'),
    (2, '19'),
    (3, '199'),
    (4, '1999'),         -- the '-' after the year is missing
    (5, '1999-'),
    (6, '1999-0'),
    (7, '1999-01'),      -- the '-' after the month is missing
    (8, '1999-01-'),
    (9, '1999-01-0'),
    -- ten characters parse, but the input does not end there
    (10, '1999-01-011'),
    -- ten characters parse, and a field is out of range
    (11, '1999-00-10'),  -- month 0
    (12, '1999-01-00'),  -- day 0
    (13, '1999-13-10'),  -- month 13
    (14, '1999-02-30'),  -- 1999 is not a leap year, February has 28 days
    -- the epoch of the Modified Julian Day
    (15, '1858-11-17'))
ORDER BY n;
