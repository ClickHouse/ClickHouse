-- Unmatched `Decimal` values of the three-argument `transform` must be rescaled to the scale of the result type.

SELECT x, transform(x, [toDecimal32('9.9', 1)], [toDecimal64('100.001', 3)]) AS t, toTypeName(t)
FROM values('x Decimal32(1)', ('1.5'), ('9.9'), ('-2.7'), ('0.1'), ('-0.5'), ('0'));

SELECT x, transform(x, [toDecimal32('9.9', 1)], [toDecimal64('100.00001', 5)]) AS t
FROM values('x Decimal32(1)', ('1.5'), ('9.9'), ('-2.7'));

SELECT x, transform(x, [CAST('9.9', 'Decimal(5, 1)')], [CAST('1.25', 'Decimal(5, 2)')]) AS t, toTypeName(t)
FROM values('x Decimal(5, 1)', ('1.5'), ('9.9'), ('-2.7'));

SELECT x, transform(x, [toDecimal64('9.9', 1)], [toDecimal64('100.001', 3)]) AS t
FROM values('x Decimal64(1)', ('1.5'), ('9.9'), ('-2.7'));

SELECT transform(toDecimal32('1.5', 1), [toDecimal32('9.9', 1)], [toDecimal64('100.001', 3)]);
SELECT transform(materialize(toDecimal32('1.5', 1)), [toDecimal32('9.9', 1)], [toDecimal64('100.001', 3)]);

-- Same scale and the four-argument form keep working.
SELECT x, transform(x, [toDecimal32('9.9', 1)], [toDecimal32('100.1', 1)]) AS t
FROM values('x Decimal32(1)', ('1.5'), ('9.9'));
SELECT x, transform(x, [toDecimal32('9.9', 1)], [toDecimal64('100.001', 3)], toDecimal64('7.5', 3)) AS t
FROM values('x Decimal32(1)', ('1.5'), ('9.9'));
SELECT x, transform(x, [toDecimal32('9.9', 1)], [toDecimal64('100.001', 3)], materialize(toDecimal64('7.5', 3))) AS t
FROM values('x Decimal32(1)', ('1.5'), ('9.9'));

-- Rescaling within `Decimal32` with a larger scale difference.
SELECT x, transform(x, [toDecimal32(9, 0)], [toDecimal32('0.12345678', 8)]) AS t, toTypeName(t)
FROM values('x Decimal32(0)', (1), (-3), (9));

-- A value that does not fit after rescaling throws, as `CAST` does.
SELECT transform(toDecimal32(123456789, 0), [toDecimal32(1, 0)], [toDecimal32('0.12345678', 8)]); -- { serverError DECIMAL_OVERFLOW }
SELECT transform(materialize(toDecimal32(123456789, 0)), [toDecimal32(1, 0)], [toDecimal32('0.12345678', 8)]); -- { serverError DECIMAL_OVERFLOW }
SELECT transform(materialize(toDecimal64(100000000000000000, 0)), [toDecimal64(1, 0)], [toDecimal64('0.1234567891', 10)]); -- { serverError DECIMAL_OVERFLOW }
