-- Overflow while copying the first stored value.
SELECT finalizeAggregation(s), finalizeAggregation(CAST(unhex(hex(s)), 'AggregateFunction(groupArrayLast(1), UInt64)'))
FROM
(
    SELECT 18446744073709551615 * (SELECT groupArrayLastState(1)(number) FROM numbers(1))
        + (SELECT groupArrayLastState(1)(number + 7) FROM numbers(1)) AS s
);

SELECT finalizeAggregation(s), finalizeAggregation(CAST(unhex(hex(s)), 'AggregateFunction(groupArrayLast(1), String)'))
FROM
(
    SELECT 18446744073709551615 * (SELECT groupArrayLastState(1)(toString(number)) FROM numbers(1))
        + (SELECT groupArrayLastState(1)(toString(number + 7)) FROM numbers(1)) AS s
);

-- Overflow from the right state's full count. After 2^64 values the next slot is 1.
WITH
    (SELECT groupArrayLastState(3)(number) FROM numbers(1)) AS z,
    z + 18446744073709551615 * z AS s,
    CAST(unhex(hex(s)), 'AggregateFunction(groupArrayLast(3), UInt64)') AS restored
SELECT finalizeAggregation(restored
    + (SELECT groupArrayLastState(3)(number + 7) FROM numbers(1))
    + (SELECT groupArrayLastState(3)(number + 8) FROM numbers(1)));
