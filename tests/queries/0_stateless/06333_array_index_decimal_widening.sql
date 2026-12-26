-- `has`, `indexOf` and `countEqual` compare a decimal array element with a differently scaled
-- decimal needle the way the `equals` operator compares the same pair, because the cast of the
-- two to their common type can overflow: `Decimal(38, 0)` and `Decimal(38, 30)` meet in
-- `Decimal(38, 30)`. Every row below prints the array function next to `equals` on the very same
-- pair of values, so the reference records their agreement and not a one-off number. A NULL needle
-- is the documented exception: it is not an element of an array that holds no NULL, so membership
-- is `0`, while the three-valued `equals` yields NULL.
-- Expected behaviour: the FunctionDocumentation blocks of `has` (src/Functions/array/has.cpp),
-- `indexOf` (src/Functions/array/indexOf.cpp) and `countEqual` (src/Functions/array/countEqual.cpp).

-- A needle that is not a decimal: the decimal comparison declines and the generic path answers.
SELECT 'int needle',
    has(materialize([toDecimal64(1, 3)]), 1), toDecimal64(1, 3) = 1,
    has(materialize([toDecimal64(1, 3)]), 2), toDecimal64(1, 3) = 2;

SELECT 'int needle indexOf',
    indexOf(materialize([toDecimal64(1, 3), toDecimal64(2, 3)]), 2), toDecimal64(2, 3) = 2;

-- A `Decimal512` needle against `Decimal64` elements: the pair is widened to `Decimal512`.
SELECT 'd512 needle',
    has(materialize([toDecimal64(1, 3)]), toDecimal512(1, 3)), toDecimal64(1, 3) = toDecimal512(1, 3),
    has(materialize([toDecimal64(1, 3)]), toDecimal512(3, 7)), toDecimal64(1, 3) = toDecimal512(3, 7);

SELECT 'd512 needle indexOf',
    indexOf(materialize([toDecimal64(1, 3), toDecimal64(2, 3)]), toDecimal512(2, 7)),
    toDecimal64(2, 3) = toDecimal512(2, 7);

-- The common type of the pair overflows: rescaling 1000000000 to scale 30 does not fit
-- `Decimal128`. The element is still reported as absent instead of raising DECIMAL_OVERFLOW.
SELECT 'overflowing common type',
    has(materialize([toDecimal128(1000000000, 0)]), toDecimal128(1, 30)),
    toDecimal128(1000000000, 0) = toDecimal128(1, 30),
    has(materialize([toDecimal128(1, 0)]), toDecimal128(1, 30)),
    toDecimal128(1, 0) = toDecimal128(1, 30);

-- A value too wide for `Decimal128` stays exact while it is widened for the comparison.
WITH toDecimal256('123456789012345678901234567890123456789', 0) AS wide,
     toDecimal512('123456789012345678901234567890123456789.0', 1) AS same_value,
     toDecimal512('123456789012345678901234567890123456788.0', 1) AS other_value
SELECT 'wide value',
    has(materialize([wide]), same_value), wide = same_value,
    has(materialize([wide]), other_value), wide = other_value;

SELECT 'countEqual',
    countEqual(materialize([toDecimal64(1, 3), toDecimal64(1, 3), toDecimal64(2, 3)]), toDecimal512(1, 7)),
    toDecimal64(1, 3) = toDecimal512(1, 7);

-- A constant `Nullable` needle keeps its nullability until the decimal comparison unwraps it.
SELECT 'const nullable needle',
    has(materialize([toDecimal64(1, 3)]), CAST(1, 'Nullable(Decimal32(1))')),
    toDecimal64(1, 3) = CAST(1, 'Nullable(Decimal32(1))'),
    has(materialize([toDecimal64(1, 3)]), NULL);

-- A non-constant `Nullable` needle: the NULL row is not found, the other row is.
SELECT 'nullable needle rows', n,
    has(materialize([toDecimal64(1, 3)]), n), toDecimal64(1, 3) = n
FROM (SELECT arrayJoin([CAST(1, 'Nullable(Decimal32(1))'), NULL]) AS n)
ORDER BY n NULLS LAST;
