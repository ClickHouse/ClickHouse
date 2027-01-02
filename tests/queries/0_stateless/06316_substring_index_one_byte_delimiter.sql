-- substringIndex and substringIndexUTF8 find a one-byte delimiter 16 bytes at a time, and skip 64 bytes without it at once.
-- Each check compares them with splitByChar and prints the number of rows and of mismatches.

-- One delimiter at every position of every length up to 140 bytes: both edges of each block of 16 and 64 bytes.
SELECT 'one delimiter', count(), countIf(substringIndex(s, '.', n) != e), countIf(substringIndexUTF8(s, '.', n) != e)
FROM
(
    SELECT s, n, arrayStringConcat(if(n > 0, arraySlice(splitByChar('.', s), 1, n), arraySlice(splitByChar('.', s), n)), '.') AS e
    FROM
    (
        SELECT concat(repeat('a', pos), '.', repeat('b', len - pos - 1)) AS s
        FROM (SELECT number + 1 AS len FROM numbers(140))
        ARRAY JOIN range(len) AS pos
    )
    ARRAY JOIN [-3, -2, -1, 1, 2, 3] AS n
);

-- No delimiter at all, at every length up to 300 bytes.
SELECT 'no delimiter', count(), countIf(substringIndex(s, '.', n) != s), countIf(substringIndexUTF8(s, '.', n) != s)
FROM (SELECT repeat('a', number) AS s FROM numbers(300))
ARRAY JOIN [-2, -1, 1, 2] AS n;

-- Random strings: dense and sparse delimiters, counts that cross blocks, non-ASCII text.
SELECT 'random', count(), countIf(substringIndex(s, '.', n) != e), countIf(substringIndexUTF8(s, '.', n) != e)
FROM
(
    SELECT s, n, arrayStringConcat(if(n > 0, arraySlice(splitByChar('.', s), 1, n), arraySlice(splitByChar('.', s), n)), '.') AS e
    FROM
    (
        SELECT
            arrayStringConcat(arrayMap(i -> multiIf(cityHash64(number, i) % [3, 17, 97][number % 3 + 1] = 0, '.', cityHash64(number, i, 1) % 4 = 0, 'é', 'a'), range(number % 300))) AS s,
            toInt64(cityHash64(number) % 25) - 12 AS n
        FROM numbers(30000)
    )
    WHERE n != 0
);

-- A one-byte delimiter that is not ASCII: substringIndexUTF8 accepts it as one code point, and finds its bytes.
SELECT 'non-ASCII byte', count(), countIf(substringIndexUTF8(s, '\xC3', n) != substringIndex(s, '\xC3', n)), countIf(substringIndex(s, '\xC3', n) != e)
FROM
(
    SELECT s, n, arrayStringConcat(if(n > 0, arraySlice(splitByChar('\xC3', s), 1, n), arraySlice(splitByChar('\xC3', s), n)), '\xC3') AS e
    FROM
    (
        SELECT
            arrayStringConcat(arrayMap(i -> if(cityHash64(number, i) % 7 = 0, 'é', 'a'), range(number % 150))) AS s,
            toInt64(cityHash64(number) % 9) - 4 AS n
        FROM numbers(10000)
    )
    WHERE n != 0
);

-- A constant count, a constant string, and the limits of Int64.
SELECT substringIndex(concat(repeat('a', 70), '.b.c'), '.', 2), substringIndexUTF8(concat('官网', repeat('a', 70), '.b.c'), '.', -2);
SELECT n, concat('[', substringIndex('www.clickhouse.com.example.org', '.', n), ']'), concat('[', substringIndexUTF8('官网www.clickhouse.com.example.org', '.', n), ']') FROM (SELECT arrayJoin([-5, -4, -1, 0, 1, 4, 5]) AS n);
SELECT substringIndex(repeat('a.', 40), '.', -9223372036854775808) = repeat('a.', 40), substringIndex(repeat('a.', 40), '.', 9223372036854775807) = repeat('a.', 40);
