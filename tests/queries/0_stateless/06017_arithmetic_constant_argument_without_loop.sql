-- Most of the binary arithmetic operations do not have a separate loop for a constant argument:
-- the constant is repeated in a buffer, and the loop over two columns processes the rows by blocks.
-- The result must be the same as with a column that has this value in every row,
-- for more rows than there are in a block.

SELECT 'left constant',
    sum(gcd(360, x) != gcd(materialize(360), x)),
    sum(lcm(36, x) != lcm(materialize(36), x)),
    sum(midpoint(100, x) != midpoint(materialize(100), x)),
    sum(positiveModulo(-1000003, x) != positiveModulo(materialize(-1000003), x)),
    sum(moduloOrZero(1000003, x) != moduloOrZero(materialize(1000003), x)),
    sum(intDivOrZero(1000003, x) != intDivOrZero(materialize(1000003), x)),
    sum(bitTest(12345678901, x % 64) != bitTest(materialize(12345678901), x % 64)),
    sum(bitRotateLeft(12345678901, x) != bitRotateLeft(materialize(12345678901), x)),
    sum(bitRotateRight(12345678901, x) != bitRotateRight(materialize(12345678901), x)),
    sum(bitHammingDistance(12345678901, x) != bitHammingDistance(materialize(12345678901), x))
FROM (SELECT number * 7 + 1 AS x FROM numbers(1000));

SELECT 'right constant',
    sum(gcd(x, 360) != gcd(x, materialize(360))),
    sum(lcm(x, 36) != lcm(x, materialize(36))),
    sum(midpoint(x, 100) != midpoint(x, materialize(100))),
    sum(midpoint(toFloat64(x), 0.5) != midpoint(toFloat64(x), materialize(0.5))),
    sum(midpoint(toInt8(x), toInt128(-7)) != midpoint(toInt8(x), materialize(toInt128(-7)))),
    sum(gcd(toUInt8(x % 100 + 1), toUInt256(360)) != gcd(toUInt8(x % 100 + 1), materialize(toUInt256(360))))
FROM (SELECT number * 7 + 1 AS x FROM numbers(1000));

-- The functions that return NULL instead of an exception: the divisor is zero in every seventh row.
SELECT 'or null',
    sum(ifNull(toString(divideOrNull(1000003, x)), 'NULL') != ifNull(toString(divideOrNull(materialize(1000003), x)), 'NULL')),
    sum(ifNull(toString(intDivOrNull(1000003, x)), 'NULL') != ifNull(toString(intDivOrNull(materialize(1000003), x)), 'NULL')),
    sum(ifNull(toString(moduloOrNull(1000003, x)), 'NULL') != ifNull(toString(moduloOrNull(materialize(1000003), x)), 'NULL')),
    sum(ifNull(toString(positiveModuloOrNull(-1000003, x)), 'NULL') != ifNull(toString(positiveModuloOrNull(materialize(-1000003), x)), 'NULL')),
    countIf(intDivOrNull(1000003, x) IS NULL)
FROM (SELECT number % 7 AS x FROM numbers(1000));

-- A `Nullable` divisor: the rows with NULL are not calculated, so the zero that is under a NULL does not matter.
SELECT 'nullable divisor',
    sum(ifNull(toString(positiveModulo(-1000003, x)), 'NULL') != ifNull(toString(positiveModulo(materialize(-1000003), x)), 'NULL')),
    countIf(positiveModulo(-1000003, x) IS NULL),
    sum(positiveModulo(-1000003, x))
FROM (SELECT if(number % 3 = 0, NULL, number + 1) AS x FROM numbers(1000));

-- The exception for a zero divisor in the last block.
SELECT sum(positiveModulo(1000003, if(number = 900, 0, number + 1))) FROM numbers(1000); -- { serverError ILLEGAL_DIVISION }
SELECT sum(gcd(360, if(number = 900, 0, number + 1))) FROM numbers(1000); -- { serverError ILLEGAL_DIVISION }

-- Some values, to see that the constant is on the right side of the operation.
SELECT number, positiveModulo(-7, number + 1), bitRotateLeft(toUInt8(129), number), midpoint(toUInt8(200), toUInt8(number)), gcd(12, number + 1)
FROM numbers(300) WHERE number IN (0, 1, 2, 255, 256, 257, 299) ORDER BY number;
