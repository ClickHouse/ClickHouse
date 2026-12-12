-- `Variant` and `Dynamic` null adapters must propagate the nested `If` admission.
SELECT uniqExactIfOrNull(CAST(toUInt64(1), 'Variant(UInt64, String)'), toUInt8(0)),
       uniqExactIfOrNull(CAST(toUInt64(1), 'Dynamic'), toUInt8(0));
SELECT uniqExactIfOrNull(CAST(number, 'Variant(UInt64, String)'), number % 2 = 1),
       uniqExactIfOrNull(CAST(number, 'Dynamic'), number % 2 = 1)
FROM numbers(6);
SELECT toUInt8(number % 2) AS k,
       uniqExactIfOrNull(CAST(number, 'Variant(UInt64, String)'), number % 2 = 1),
       uniqExactIfOrNull(CAST(number, 'Dynamic'), number % 2 = 1)
FROM numbers(6) GROUP BY k ORDER BY k;

-- Internal `NULL` values are skipped even when their condition is true.
SELECT uniqExactIfOrNull(CAST(NULL, 'Variant(UInt64, String)'), toUInt8(1)),
       uniqExactIfOrNull(CAST(NULL, 'Dynamic'), toUInt8(1));
SELECT uniqExactIfOrNull(CAST(if(number % 3 = 0, NULL, number), 'Variant(UInt64, String)'), toUInt8(1)),
       uniqExactIfOrNull(CAST(if(number % 3 = 0, NULL, number), 'Dynamic'), toUInt8(1))
FROM numbers(6);

-- Admission also propagates through `Distinct`, array elements and extremal-key selection.
SELECT uniqExactIfDistinctOrNull(CAST(number, 'Variant(UInt64, String)'), number > 100),
       uniqExactIfDistinctOrNull(CAST(number, 'Dynamic'), number > 100)
FROM numbers(6);
SELECT uniqExactIfArrayOrNull(CAST([1, 2, 3]::Array(UInt64), 'Array(Variant(UInt64, String))'), [0, 0, 0]),
       uniqExactIfArrayOrNull(CAST([1, 2, 3]::Array(UInt64), 'Array(Dynamic)'), [0, 0, 0]);
SELECT uniqExactIfArrayOrNull(CAST([1, NULL, 1, 2]::Array(Nullable(UInt64)), 'Array(Variant(UInt64, String))'), [1, 1, 1, 1]),
       uniqExactIfArrayOrNull(CAST([1, NULL, 1, 2]::Array(Nullable(UInt64)), 'Array(Dynamic)'), [1, 1, 1, 1]);
SELECT uniqExactIfArgMinOrNull(CAST(number, 'Variant(UInt64, String)'), number > 100, number),
       uniqExactIfArgMinOrNull(CAST(number, 'Dynamic'), number > 100, number)
FROM numbers(10);
SELECT uniqExactIfArgMinOrNull(CAST(number, 'Variant(UInt64, String)'), number < 9, 9 - number),
       uniqExactIfArgMaxOrNull(CAST(number, 'Dynamic'), number < 9, number)
FROM numbers(10) SETTINGS max_threads = 1;
SELECT uniqExactIfArgMinOrNull(CAST(number, 'Variant(UInt64, String)'), number > 0, 9 - number),
       uniqExactIfArgMaxOrNull(CAST(number, 'Dynamic'), number > 0, number)
FROM numbers(10) SETTINGS max_threads = 1;

-- Partial states retain rejection and combine accepted input without changing the state layout.
SELECT uniqExactIfOrNullMerge(v), uniqExactIfOrNullMerge(d)
FROM
(
    SELECT uniqExactIfOrNullState(CAST(number, 'Variant(UInt64, String)'), number > 100) AS v,
           uniqExactIfOrNullState(CAST(number, 'Dynamic'), number > 100) AS d
    FROM numbers(6) GROUP BY number % 3
);
SELECT uniqExactIfOrNullMerge(v), uniqExactIfOrNullMerge(d)
FROM
(
    SELECT uniqExactIfOrNullState(CAST(number, 'Variant(UInt64, String)'), number % 2 = 1) AS v,
           uniqExactIfOrNullState(CAST(number, 'Dynamic'), number % 2 = 1) AS d
    FROM numbers(6) GROUP BY number % 3
);
SELECT uniqExactIfArgMinOrNullMerge(v), uniqExactIfArgMinOrNullMerge(d)
FROM
(
    SELECT uniqExactIfArgMinOrNullState(CAST(number, 'Variant(UInt64, String)'), number < 9, 9 - number) AS v,
           uniqExactIfArgMinOrNullState(CAST(number, 'Dynamic'), number < 9, 9 - number) AS d
    FROM numbers(10) GROUP BY number % 3
);
SELECT uniqExactIfOrDefault(CAST(number, 'Variant(UInt64, String)'), number > 100),
       uniqExactIfOrDefault(CAST(number, 'Dynamic'), number > 100)
FROM numbers(6);
