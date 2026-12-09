-- The result type still includes a deferred argument even when it supplies no rows.
SELECT firstNonDefault(materialize(toUInt8(1)), intDiv(toUInt64(10), number)) AS result, toTypeName(result)
FROM numbers(1) SETTINGS short_circuit_function_evaluation = 'enable';

-- Each later argument runs only on rows left unresolved by all preceding arguments.
SELECT
    number,
    firstNonDefault(
        materialize(toUInt64(0)),
        toUInt64(number = 0),
        toUInt64(intDiv(toUInt64(9), number) % 2),
        intDiv(toUInt64(12), toUInt64(number - 1)))
FROM numbers(5) ORDER BY number SETTINGS short_circuit_function_evaluation = 'enable';

-- `0` is a non-default value for `Nullable(UInt64)`.
SELECT firstNonDefault(if(number = 0, toNullable(toUInt64(0)), NULL), intDiv(toUInt64(10), number))
FROM numbers(3) ORDER BY number SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT firstNonDefault(toUInt64(number != 0), intDiv(toUInt64(10), number))
FROM numbers(2) SETTINGS short_circuit_function_evaluation = 'enable'; -- { serverError ILLEGAL_DIVISION }

SELECT firstNonDefault(materialize(toUInt64(1)), intDiv(toUInt64(10), number))
FROM numbers(1) SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError ILLEGAL_DIVISION }

SELECT firstNonDefault(materialize(toUInt64(1)), 'hello')
FROM numbers(1) SETTINGS short_circuit_function_evaluation = 'force_enable'; -- { serverError NO_COMMON_TYPE }
