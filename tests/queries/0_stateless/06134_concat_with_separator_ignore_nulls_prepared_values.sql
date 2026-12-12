-- A. The input column is full, with repeated offsets at the beginning.
WITH concatWithSeparatorIgnoreNulls('', if(number < 2, '', unhex('780079'))) AS r
SELECT count() = 3, countIf(hex(r) = ['', '', '780079'][number + 1]) = 3
FROM numbers(3) SETTINGS max_threads = 1;

-- B and D. Order, empty strings, mixed constants, nullable bytes, and padding.
WITH
    CAST(multiIf(number IN (1, 4), NULL, number = 3, unhex('780079'), '') AS Nullable(String)) AS a,
    CAST(multiIf(number IN (1, 2), NULL, number = 4, 'z', '') AS Nullable(String)) AS b,
    toFixedString(if(number = 3, 'q', ''), 2) AS f,
    hex(concatWithSeparatorIgnoreNulls(unhex('C2B7'), a, b)) AS r,
    hex(concatWithSeparatorIgnoreNulls('', a, NULL, b, 'k')) AS s,
    concatWithSeparatorIgnoreNulls(toNullable(toFixedString('|', 2)), a, f) AS t
SELECT
    countIf(r = ['C2B7', '', '', '780079C2B7', '7A'][number + 1]) = 5,
    countIf(s = ['6B', '6B', '6B', '7800796B', '7A6B'][number + 1]) = 5,
    countIf(hex(t) = ['7C000000', '0000', '7C000000', '7800797C007100', '0000'][number + 1]) = 5,
    any(toTypeName(t)) = 'Nullable(String)',
    count() = 5
FROM numbers(5) SETTINGS max_threads = 1;

-- C. All-empty output on the exact-size path.
SELECT count() = 4 AND sum(length(concatWithSeparatorIgnoreNulls('', materialize(''), ''))) = 0
FROM numbers(4);

-- Numeric null maps and separators.
SELECT
    n,
    hex(concatWithSeparatorIgnoreNulls('|', a, b)),
    hex(concatWithSeparatorIgnoreNulls('', a, b)),
    toTypeName(concatWithSeparatorIgnoreNulls(toNullable('|'), a, b))
FROM values(
    'n UInt8, a Nullable(Int32), b Nullable(Float64)',
    (0, NULL, NULL), (1, NULL, 0.), (2, -2, NULL), (3, 1, 1.5), (4, 0, 0.))
ORDER BY n;

-- Mixed `Dynamic`, `Variant`, and nullable numeric values.
SELECT n, hex(concatWithSeparatorIgnoreNulls('|', d, v, a))
FROM values(
    'n UInt8, d Dynamic, v Variant(String, UInt64), a Nullable(Int32)',
    (0, NULL, NULL, NULL), (1, 'x', NULL, 0), (2, NULL, 7, NULL), (3, 'z', 'y', 2), (4, NULL, 0, 0))
ORDER BY n;

-- Empty strings participate in separator counting.
SELECT n, hex(concatWithSeparatorIgnoreNulls('|', s, a))
FROM values(
    'n UInt8, s Nullable(String), a Nullable(Int32)',
    (0, NULL, NULL), (1, '', 0), (2, 'x', NULL), (3, NULL, 2), (4, '', NULL))
ORDER BY n;
