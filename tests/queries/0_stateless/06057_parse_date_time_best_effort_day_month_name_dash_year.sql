-- A day, then a month name followed by a dash or a slash and the year ('08 Nov-2024'), must be parsed like '08-Nov-2024'.
-- The '-2024' was read as a time zone offset, and the year was taken from today.

SELECT parseDateTimeBestEffort('08 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffort('8 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffort('08 November-2024', 'UTC');
SELECT parseDateTimeBestEffort('08 Nov/2024', 'UTC');
SELECT parseDateTimeBestEffort('08Nov-2024', 'UTC');
SELECT parseDateTimeBestEffort('Fri, 08 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffort('08 Nov-2024 10:00:00', 'UTC');
SELECT parseDateTimeBestEffort('08 Nov-2024 10:00:00 -0800', 'UTC');
SELECT parseDateTimeBestEffort('08 Nov-24', 'UTC');
SELECT parseDateTimeBestEffort('08 Nov-24', 'UTC') = parseDateTimeBestEffort('08-Nov-24', 'UTC');
SELECT
    parseDateTimeBestEffort('08 Nov-2024', 'UTC') = parseDateTimeBestEffort('08 Nov 2024', 'UTC'),
    parseDateTimeBestEffort('08 Nov-2024', 'UTC') = parseDateTimeBestEffort('08-Nov-2024', 'UTC');
SELECT parseDateTimeBestEffortUS('08 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffortOrNull('08 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffortOrZero('08 Nov-2024', 'UTC');
SELECT parseDateTime64BestEffort('08 Nov-2024 10:00:00.123', 3, 'UTC');
SELECT * FROM format(CSV, 'd DateTime(\'UTC\')', '08 Nov-2024') SETTINGS date_time_input_format = 'best_effort';
SELECT toTypeName(c1) FROM format(CSV, '08 Nov-2024') SETTINGS date_time_input_format = 'best_effort';

-- A malformed year or day is rejected, as in '08-Nov-YYYY'.
SELECT parseDateTimeBestEffortOrNull('08 Nov-202', 'UTC');
SELECT parseDateTimeBestEffortOrNull('08 Nov-5', 'UTC');
SELECT parseDateTimeBestEffortOrNull('31 Nov-2024', 'UTC');
SELECT parseDateTimeBestEffortOrNull('29 Feb-2023', 'UTC');
SELECT parseDateTimeBestEffort('29 Feb-2024', 'UTC');

-- Only '-' and '/' are handled after a month name; a '.' is not, as before.
SELECT parseDateTimeBestEffortOrNull('08 Nov.2024', 'UTC');
