-- Comparing Date/Date32 with a compact best-effort date-and-time string whose time zone contains a colon after
-- the fractional part: the digits beyond microseconds must not be dropped.

SET session_timezone = 'UTC';
SET cast_string_to_date_time_mode = 'best_effort';

SELECT materialize(toDate('2026-01-01')) = '2026-01-01T000000.000000001+00:00', materialize(toDate('2026-01-01')) < '2026-01-01T000000.000000001+00:00';
SELECT '2026-01-01T000000.000000001+00:00' = materialize(toDate('2026-01-01')), '2026-01-01T000000.000000001+00:00' > materialize(toDate('2026-01-01'));
SELECT toDate32('2026-01-01') = '2026-01-01T000000.000000001+00:00', toDate32('2026-01-01') < '2026-01-01T000000.000000001+00:00';
SELECT materialize(toDate('2026-01-01')) = '2026-01-01T000000.000000000+00:00', materialize(toDate('2026-01-01')) < '2026-01-01T000000.000000000+00:00';
