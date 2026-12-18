-- `kqlToTimespan()` is a cast, so a string it cannot turn into a timespan becomes null, while a
-- number of days that does not fit the carrier is rejected outright. Expected behaviour: the
-- `FunctionDocumentation` of `src/Functions/Kusto/FunctionKQLToTimespan.cpp` - "a number counts
-- days, and a string is read as `[-][d.]hh:mm:ss[.fffffff]` - converting to `NULL` when it does
-- not parse", returning "the value as an interval of nanoseconds".

SELECT '-- a nullable string column keeps its nulls and reads the other rows --';
SELECT i, kqlToTimespan(x)
FROM values('i UInt8, x Nullable(String)', (1, '0.00:01:00'), (2, NULL), (3, '-1.00:00:00'))
ORDER BY i;

SELECT '-- a FixedString is read without the zero bytes it pads with --';
SELECT kqlToTimespan(toFixedString('0.00:01:00', 20));
SELECT kqlToTimespan(toFixedString('-1.00:00:00', 16));

SELECT '-- a timespan past the nanosecond carrier casts to null, as an unreadable one does --';
SELECT kqlToTimespan('106751.00:00:00');
SELECT kqlToTimespan('106752.00:00:00');

SELECT '-- but a number of days that does not fit is an error, not a null --';
SELECT kqlToTimespan(inf); -- { serverError BAD_ARGUMENTS }
SELECT kqlToTimespan(1e30); -- { serverError BAD_ARGUMENTS }
SELECT kqlToTimespan(-1e30); -- { serverError BAD_ARGUMENTS }
