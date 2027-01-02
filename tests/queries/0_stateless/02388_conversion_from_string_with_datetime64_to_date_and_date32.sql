SELECT toDate('2022-08-22 01:02:03');
SELECT toDate32('2022-08-22 01:02:03');

SELECT toDate('2022-08-22 01:02:03.1');
SELECT toDate32('2022-08-22 01:02:03.1');

SELECT toDate('2022-08-22 01:02:03.123456');
SELECT toDate32('2022-08-22 01:02:03.123456');

SELECT toDate('2022-08-22T01:02:03');
SELECT toDate32('2022-08-22T01:02:03');

SELECT toDate('2022-08-22T01:02:03.1');
SELECT toDate32('2022-08-22T01:02:03.1');

SELECT toDate('2022-08-22T01:02:03.123456');
SELECT toDate32('2022-08-22T01:02:03.123456');


SELECT toDate('2022-08-22+01:02:03'); -- { serverError CANNOT_PARSE_TEXT }
SELECT toDate32('2022-08-22+01:02:03'); -- { serverError CANNOT_PARSE_TEXT }

SELECT toDate('2022-08-22 01:02:0'); -- { serverError CANNOT_PARSE_TEXT }
SELECT toDate32('2022-08-22 01:02:0'); -- { serverError CANNOT_PARSE_TEXT }

-- Rejected like by `toDateTime64`: a fractional separator must be followed by a digit.
SELECT toDate('2022-08-22 01:02:03.'); -- { serverError CANNOT_PARSE_TEXT }
SELECT toDate32('2022-08-22 01:02:03.'); -- { serverError CANNOT_PARSE_TEXT }

SELECT toDate('2022-08-22 01:02:03.111a'); -- { serverError CANNOT_PARSE_TEXT }
SELECT toDate32('2022-08-22 01:02:03.2b'); -- { serverError CANNOT_PARSE_TEXT }

SELECT toDate('2022-08-22 01:02:03.a'); -- { serverError CANNOT_PARSE_TEXT }
SELECT toDate32('2022-08-22 01:02:03.b'); -- { serverError CANNOT_PARSE_TEXT }
