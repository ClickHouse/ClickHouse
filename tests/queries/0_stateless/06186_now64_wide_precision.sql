SELECT toTypeName(now64(toUInt128('18446744073709551619'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toInt128('-18446744073709551613'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt256('340282366920938463463374607431768211459'))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt64(4294967299))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toInt256(-1))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toTypeName(now64(toUInt128(10))); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT toTypeName(now64(toUInt128(0))), toTypeName(now64(toInt256(9)));
