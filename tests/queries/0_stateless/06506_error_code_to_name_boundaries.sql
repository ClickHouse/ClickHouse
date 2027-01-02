SELECT errorCodeToName(0), errorCodeToName(252);
SELECT errorCodeToName(nan), errorCodeToName(-nan), errorCodeToName(inf), errorCodeToName(-inf), errorCodeToName(1e25);
SELECT errorCodeToName(4294967296), errorCodeToName(4294967548), errorCodeToName(-4294967296);
SELECT errorCodeToName(toUInt128('18446744073709551616')), errorCodeToName(toUInt128('18446744073709551868'));
SELECT errorCodeToName(toInt128('18446744073709551616')), errorCodeToName(toInt128('-18446744073709551616'));
SELECT errorCodeToName(toDecimal32(252, 2)), errorCodeToName(toDecimal64(252, 4)), errorCodeToName(toDecimal128(252, 6));
SELECT errorCodeToName(toDecimal128(4294967548, 2));
SELECT errorCodeToName(toFloat32(252)), errorCodeToName(toFloat64(252));
SELECT errorCodeToName(toBFloat16(0)), errorCodeToName(toBFloat16(nan));
