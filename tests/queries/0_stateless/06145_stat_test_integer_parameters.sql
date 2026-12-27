-- https://github.com/ClickHouse/ClickHouse/issues/140137
-- Integer and decimal parameters of meanZTest and the t-test functions work like float parameters.

SELECT round(tupleElement(r, 1), 6), round(tupleElement(r, 2), 6), round(tupleElement(r, 3), 6), round(tupleElement(r, 4), 6)
FROM (SELECT meanZTest(1, 1, 0.95)(number, number % 2) AS r FROM numbers(10));

SELECT meanZTest(1, 1, 0.95)(number, number % 2) = meanZTest(1., 1., 0.95)(number, number % 2) FROM numbers(10);
SELECT meanZTest(2, 3, 0.95)(number, number % 2) = meanZTest(2., 3., 0.95)(number, number % 2) FROM numbers(10);
SELECT meanZTest(1, 1, toDecimal32(0.95, 2))(number, number % 2) = meanZTest(1., 1., 0.95)(number, number % 2) FROM numbers(10);
SELECT studentTTest(toDecimal32(0.95, 2))(number, number % 2) = studentTTest(0.95)(number, number % 2) FROM numbers(10);
SELECT welchTTest(toDecimal64(0.95, 2))(number, number % 2) = welchTTest(0.95)(number, number % 2) FROM numbers(10);
SELECT studentTTestOneSample(toDecimal32(0.95, 2))(number, 5) = studentTTestOneSample(0.95)(number, 5) FROM numbers(10);

-- Integers wider than 64 bits.
SELECT meanZTest(toUInt128(2), toInt128(3), 0.95)(number, number % 2) = meanZTest(2., 3., 0.95)(number, number % 2) FROM numbers(10);
SELECT meanZTest(toUInt256(2), toInt256(3), 0.95)(number, number % 2) = meanZTest(2., 3., 0.95)(number, number % 2) FROM numbers(10);
SELECT meanZTest(toUInt512(2), toInt512(3), 0.95)(number, number % 2) = meanZTest(2., 3., 0.95)(number, number % 2) FROM numbers(10);
SELECT studentTTest(toUInt256(1))(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }

-- An integer confidence level is out of range; the error says so instead of BAD_GET.
SELECT studentTTest(1)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT welchTTest(0)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT studentTTestOneSample(1)(number, 5) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT meanZTest(1, 1, 1)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT meanZTest(-1, 1, 0.95)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }

-- Parameters that are not numbers.
SELECT studentTTest('0.95')(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT welchTTest(NULL)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }
SELECT meanZTest(1, 'a', 0.95)(number, number % 2) FROM numbers(10); -- { serverError BAD_ARGUMENTS }

-- studentTTestOneSample takes exactly two arguments.
SELECT studentTTestOneSample(number) FROM numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT studentTTestOneSample(number, 5, 6) FROM numbers(10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
