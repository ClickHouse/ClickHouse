SELECT toTypeName(now64(toUInt128('18446744073709551619'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toInt128('-18446744073709551613'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt256('340282366920938463463374607431768211459'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt64(4294967299))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toInt256(-1))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt128(10))); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT toTypeName(now64(toUInt128(0))), toTypeName(now64(toInt256(9)));

-- The low 64 bits alone would give a valid precision.
SELECT toTypeName(nowInBlock64(toUInt128('18446744073709551619'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(nowInBlock64(toInt128('-18446744073709551613'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(makeDateTime64(2020, 1, 1, 0, 0, 0, 0, toUInt256('340282366920938463463374607431768211459'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(YYYYMMDDhhmmssToDateTime64(20200101000000, toInt256('-18446744073709551610'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(nowInBlock64(toUInt512('18446744073709551616'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(makeDateTime64(2020, 1, 1, 0, 0, 0, 0, toInt512('-18446744073709551607'))); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT toTypeName(nowInBlock64(toUInt128(0))),
       toTypeName(makeDateTime64(2020, 1, 1, 0, 0, 0, 0, toInt256(9))),
       toTypeName(YYYYMMDDhhmmssToDateTime64(20200101000000, toUInt512(6)));

SELECT makeDateTime64(2020, 1, 1, 0, 0, 0, 123, toUInt128(3), 'UTC'),
       YYYYMMDDhhmmssToDateTime64(20200101000000, toInt256(6), 'UTC');
