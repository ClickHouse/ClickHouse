-- The remainder of a `Fixed/` name has to be exactly `UTC±HH:MM:SS`, the only spelling `cctz`
-- understands, so that one offset has one name and with it one entry of the `DateLUT` cache, which
-- never evicts anything. `docs/reference/data-types/datetime.mdx` states the supported set: the
-- names that `system.time_zones` lists, plus a fixed offset spelled `Fixed/UTC±HH:MM:SS`, and "any
-- other name is rejected".
--
-- `05098` and `05218` cover a remainder of the wrong length and components out of range. What the
-- shape check also rejects is a remainder of the right length whose `UTC` literal, sign, separators
-- or digits are not where they belong: `cctz` would read such a name as whatever offset its digits
-- happen to spell, which gives one offset several names, and with them several entries of the cache.

-- A 12-byte remainder that does not start with the `UTC` literal.
SELECT toDateTime(0, 'Fixed/GMT+01:15:00'); -- { serverError BAD_ARGUMENTS }

-- Neither `+` nor `-` where the sign belongs.
SELECT toDateTime(0, 'Fixed/UTC*01:15:00'); -- { serverError BAD_ARGUMENTS }

-- Something other than `:` where a separator belongs.
SELECT toDateTime(0, 'Fixed/UTC+01-15:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime64(0, 3, 'Fixed/UTC+01:15-00'); -- { serverError BAD_ARGUMENTS }

-- A non-digit where a digit belongs, in either position of any of the three components.
SELECT toDateTime(0, 'Fixed/UTC+ab:15:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Fixed/UTC+0b:15:00'); -- { serverError BAD_ARGUMENTS }
SELECT toDateTime(0, 'Fixed/UTC+01:ab:00'); -- { serverError BAD_ARGUMENTS }
SELECT CAST(0 AS DateTime('Fixed/UTC+01:15:ab')); -- { serverError BAD_ARGUMENTS }

-- The setting is validated where it is set, so it cannot be accepted and then fail on every query.
SET session_timezone = 'Fixed/UTC*01:15:00'; -- { serverError BAD_ARGUMENTS }

-- A canonical fixed offset is accepted: the shape check rejects only the misspellings above.
SELECT toDateTime(0, 'Fixed/UTC+03:45:00');
