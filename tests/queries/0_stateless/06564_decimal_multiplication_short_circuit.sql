-- The product of a `Decimal` throws `DECIMAL_OVERFLOW` for the rows where it does not fit,
-- so it is not calculated for the rows that are not selected by `if`.
-- Only the row 0 selects the product; the product for the row 17 does not fit into `Decimal(38, 0)`.

SELECT if(number = 0, toDecimal128('10000000000000000000000000000000000000', 0) * (number + 1), toDecimal128(0, 0))
FROM numbers(20)
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT if(number = 0, toDecimal64('100000000000000000', 0) * (number + 1), toDecimal64(0, 0))
FROM numbers(200)
WHERE number IN (0, 100)
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT toDecimal128('10000000000000000000000000000000000000', 0) * (number + 1) FROM numbers(20) FORMAT Null; -- { serverError DECIMAL_OVERFLOW }
