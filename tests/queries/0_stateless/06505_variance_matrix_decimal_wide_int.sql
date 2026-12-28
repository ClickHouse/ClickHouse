-- https://github.com/ClickHouse/ClickHouse/issues/62791

SELECT
    corrMatrix(d, w) = corrMatrix(toFloat64(d), toFloat64(w)),
    covarSampMatrix(d, w) = covarSampMatrix(toFloat64(d), toFloat64(w)),
    covarPopMatrix(d, w) = covarPopMatrix(toFloat64(d), toFloat64(w))
FROM (SELECT toDecimal64(number, 2) AS d, toUInt128(number * number) AS w FROM numbers(10));

SELECT corrMatrix('a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
