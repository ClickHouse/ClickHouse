-- A timespan of a coarser kind can count more nanoseconds than Int64 holds. Converting it
-- must not wrap around and flip the sign of the bin size or the value.

SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(-9223372036855));
SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(9223372036855));
SELECT kqlBin(toIntervalSecond(7), toIntervalMillisecond(-9223372036854)), kqlBin(toIntervalSecond(7), toIntervalMillisecond(9223372036854));
SELECT kqlBin(toIntervalSecond(7), toNullable(toIntervalMillisecond(-9223372036855))), kqlBin(toIntervalSecond(7), toNullable(toIntervalMillisecond(9223372036855)));
SELECT kqlBin(materialize(toIntervalSecond(7)), toIntervalMillisecond(b)) FROM (SELECT arrayJoin([-9223372036855, 9223372036855]) AS b);
SELECT kqlBin(toIntervalSecond(-16), toIntervalMillisecond(7000)), kqlBin(toIntervalSecond(16), toIntervalSecond(7));

SELECT kqlBin(toIntervalSecond(10000000000), toIntervalNanosecond(1)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT kqlBin(toIntervalNanosecond(-1), toIntervalMillisecond(9223372036855)); -- { serverError CANNOT_CONVERT_TYPE }

SELECT kqlBinAt(toIntervalSecond(7), toIntervalMillisecond(-9223372036855), toIntervalSecond(0));
SELECT kqlBinAt(toIntervalSecond(7), toIntervalMillisecond(9223372036855), toIntervalSecond(-7));
SELECT kqlBinAt(toIntervalSecond(16), toIntervalMillisecond(7000), toIntervalSecond(1));
SELECT kqlBinAt(toIntervalSecond(10000000000), toIntervalMillisecond(1), toIntervalSecond(0)); -- { serverError CANNOT_CONVERT_TYPE }

SELECT kqlDivide(toIntervalSecond(7), toIntervalMillisecond(9223372036855)) > 0, kqlDivide(toIntervalSecond(7), toIntervalMillisecond(-9223372036855)) < 0;

SELECT kqlParameterCast(toIntervalSecond(7), 'timespan', 'x');
SELECT kqlParameterCast(toIntervalSecond(10000000000), 'timespan', 'x'); -- { serverError CANNOT_CONVERT_TYPE }

SELECT kqlBin(toIntervalNanosecond(-9223372036854775807), toIntervalNanosecond(10)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT kqlBin(toIntervalNanosecond(-9223372036854775808), toIntervalNanosecond(-1)), kqlBin(toIntervalNanosecond(-17), toIntervalNanosecond(5)), kqlBin(toIntervalNanosecond(9223372036854775807), toIntervalNanosecond(10));
SELECT kqlBinAt(toIntervalNanosecond(9223372036854775807), toIntervalNanosecond(10), toIntervalNanosecond(-9223372036854775807));

SELECT kqlBinAt(toIntervalNanosecond(-9223372036854775807), toIntervalMicrosecond(1), toIntervalNanosecond(9223372036854775807)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT kqlBinAt(toIntervalNanosecond(9223372036854775807), toIntervalMicrosecond(1), toIntervalNanosecond(-9223372036854775807));

SELECT if(n = toIntervalSecond(1), kqlBin(n, toIntervalNanosecond(1)), toIntervalNanosecond(0)) FROM values('n IntervalSecond', toIntervalSecond(1), toIntervalSecond(10000000000));
