-- murmurHash2_64 and gccMurmurHash of String values shorter than 8 bytes, which are hashed 8 at a time on CPUs with AVX-512,
-- including blocks with a value of 8 bytes or more at any position and blocks that do not end at a multiple of 8.

-- 8 groups of 8 short values at odd and even offsets, then 3 more.
SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 7, (number * 5) % 8) AS s FROM numbers(67))
ORDER BY number;

-- Blocks of 24 rows; the only value of 8 bytes or more of block b is at position b, 0 to 23.
SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM
(
    SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 11,
        if(number % 24 = intDiv(number, 24), 8 + number % 9, (number * 3) % 8)) AS s
    FROM numbers(576)
)
ORDER BY number
SETTINGS max_block_size = 24;

-- Short values only, in blocks of 1, 7, 8, 9 and 17 rows.
SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s FROM numbers(20))
ORDER BY number
SETTINGS max_block_size = 1;

SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s FROM numbers(40))
ORDER BY number
SETTINGS max_block_size = 7;

SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s FROM numbers(40))
ORDER BY number
SETTINGS max_block_size = 8;

SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s FROM numbers(40))
ORDER BY number
SETTINGS max_block_size = 9;

SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s FROM numbers(40))
ORDER BY number
SETTINGS max_block_size = 17;

-- 16 empty values, then 'a'.
SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM (SELECT number, if(number < 16, '', 'a') AS s FROM numbers(17))
ORDER BY number;

-- Wrappers of short values and two arguments.
SELECT number,
    murmurHash2_64(toNullable(s)), gccMurmurHash(toNullable(s)),
    murmurHash2_64(toLowCardinality(s)), gccMurmurHash(toLowCardinality(s)),
    murmurHash2_64([s, s2]), gccMurmurHash([s, s2]),
    murmurHash2_64((s, s2)), gccMurmurHash((s, s2)),
    murmurHash2_64(s, s2), gccMurmurHash(s, s2)
FROM
(
    SELECT number,
        substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 5, (number * 7) % 8) AS s,
        substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 3, (number * 3) % 8) AS s2
    FROM numbers(17)
)
ORDER BY number;

-- Blocks of 20 rows: each even block has one value of 8 bytes or more in its last 4 rows, each odd block has short values only.
SELECT number, murmurHash2_64(s), gccMurmurHash(s)
FROM
(
    SELECT number, substring('abcdefghijklmnopqrstuvwxyz0123456789', 1 + number % 13,
        if(intDiv(number, 20) % 2 = 0 AND number % 20 = 16 + intDiv(number, 40) % 4, 8 + number % 9, (number * 3) % 8)) AS s
    FROM numbers(160)
)
ORDER BY number
SETTINGS max_block_size = 20;
