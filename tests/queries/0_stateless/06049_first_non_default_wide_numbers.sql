-- Preserve the scale and distinguish a nullable zero from an unresolved row.
SELECT firstNonDefault(a, toDecimal64(b, 2)) AS result, toTypeName(result)
FROM values('a Nullable(Decimal64(2)), b String', (0, 'unused'), (1.25, 'unused'), (NULL, '-2.34'), (NULL, '0'))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';

-- The selected values must retain their high bits after widening.
SELECT firstNonDefault(a, toUInt128(b)) AS result
FROM values('a UInt64, b String', (42, 'unused'), (0, '18446744073709551617'), (0, '0'))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';
