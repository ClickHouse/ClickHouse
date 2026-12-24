-- A calendar function of a `Date` or a `Date32` gives the same result in every time zone, even with an explicit
-- time zone argument, which is only validated. See `allow_time_zone_dependent_functions_in_keys`.

SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_stability;

CREATE TABLE t_stability (d Date32) ENGINE = MergeTree ORDER BY dateTrunc('month', d, 'Europe/Berlin');
DROP TABLE t_stability;

CREATE TABLE t_stability (d Date, d32 Date32) ENGINE = MergeTree
ORDER BY (toYYYYMM(d, 'Europe/Berlin'), toYYYYMMDD(d32, 'America/New_York'), toDayOfWeek(d, 0, 'Europe/Berlin'), toRelativeDayNum(d, 'Asia/Kolkata'), toYear(d, 'Asia/Kolkata'), toWeek(d, 1, 'Europe/Berlin'));
DROP TABLE t_stability;

-- A date turned into a point in time takes the time zone.
CREATE TABLE t_stability (d Date) ENGINE = MergeTree ORDER BY toStartOfDay(d, 'Europe/Berlin'); -- { serverError BAD_ARGUMENTS }
