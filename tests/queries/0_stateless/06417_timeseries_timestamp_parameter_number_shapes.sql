-- Which text a time-series timestamp parameter reads as a number, and which text falls back to date parsing.
-- `timeSeriesLastToGrid` documents its timestamp parameters as "a string containing a number or a date-time text"
-- (FunctionDocumentation in src/AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesLastToGrid.cpp).
-- A text with the shape of a number is always Unix seconds, so a number that is out of range is rejected and is
-- not retried as a date; a text without that shape is retried with best-effort date-time parsing
-- (looksLikeNumber in src/Storages/TimeSeries/parseTimeSeriesTypes.cpp).

SET enable_time_series_aggregate_functions = 1;
-- The date-time parsers of the timestamp parameter read the session time zone.
SET session_timezone = 'UTC';

-- The grid below is a single point at the second the parameter denotes, so the result decodes the parameter:
-- [1] is the sample at second 31, [42] is the sample at second 1700000000.

-- Accepted shapes: hexadecimal seconds, seconds with an exponent, the same with a leading plus sign,
-- and a date-time text that has no number shape at all.
SELECT
    timeSeriesLastToGrid('0x1F', '0x1F', 1, 1)(t, v) AS hex_seconds,
    timeSeriesLastToGrid('1.7e9', '1.7e9', 1, 1)(t, v) AS exponent_seconds,
    timeSeriesLastToGrid('+1.7e9', '+1.7e9', 1, 1)(t, v) AS signed_exponent_seconds,
    timeSeriesLastToGrid('Tue, 14 Nov 2023 22:13:20 GMT', 'Tue, 14 Nov 2023 22:13:20 GMT', 1, 1)(t, v) AS rfc1123_date
FROM values('t DateTime, v Float64', (31, 1), (1700000000, 42))
FORMAT Vertical;

-- A lone plus sign: the sign is stripped and nothing is left, so this is neither a number nor a date.
SELECT timeSeriesLastToGrid('+', '+', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }

-- A hexadecimal prefix without digits keeps the number shape, so no date parsing is attempted.
SELECT timeSeriesLastToGrid('0x', '0x', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }

-- The same for the upper-case prefix, here with characters that are not hexadecimal digits.
SELECT timeSeriesLastToGrid('0XZZ', '0XZZ', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }

-- An upper-case exponent is a number shape too, so a value out of the timestamp range stays an error.
SELECT timeSeriesLastToGrid('1E30', '1E30', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }

-- An explicitly positive exponent, out of range.
SELECT timeSeriesLastToGrid('1e+30', '1e+30', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }

-- A negative exponent, with a mantissa that is still too big for a timestamp.
SELECT timeSeriesLastToGrid('99999999999999999999999e-1', '99999999999999999999999e-1', 1, 1)(t, v)
FROM values('t DateTime, v Float64', (31, 1)); -- { serverError BAD_ARGUMENTS }
