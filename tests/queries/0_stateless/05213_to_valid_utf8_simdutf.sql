SELECT 'valid UTF-8 strings across the SIMD threshold';
SELECT count(), countIf(toValidUTF8(repeat('a', number)) = repeat('a', number)) FROM numbers(301);
SELECT count(), countIf(toValidUTF8(repeat('é', number)) = repeat('é', number)) FROM numbers(151);
SELECT count(), countIf(toValidUTF8(repeat('中文🙂', number)) = repeat('中文🙂', number)) FROM numbers(81);

SELECT 'invalid strings keep the existing replacement behavior';
SELECT countIf(toValidUTF8(concat(repeat('a', number), '\xC2')) = concat(repeat('a', number), '�')) FROM numbers(1, 128);
SELECT countIf(toValidUTF8(concat(repeat('a', number), '\xC2\xFF\x80')) = concat(repeat('a', number), '�')) FROM numbers(1, 128);
SELECT countIf(toValidUTF8(concat(repeat('a', 64), '\xE2\x28\xA1', repeat('b', 64))) = concat(repeat('a', 64), '�(�', repeat('b', 64))) FROM numbers(10);
SELECT countIf(toValidUTF8(concat(repeat('a', 63), '\xE2\x82X', repeat('b', 64))) = concat(repeat('a', 63), '�X', repeat('b', 64))) FROM numbers(10);

SELECT 'validation is isolated to each ColumnString row';
SELECT
    countIf(toValidUTF8(value) = concat(repeat('a', 127), '�')),
    countIf(toValidUTF8(value) = concat('�', repeat('b', 127))),
    countIf(toValidUTF8(value) = repeat('é', 64))
FROM
(
    SELECT arrayJoin([
        concat(repeat('a', 127), '\xC2'),
        concat('\x80', repeat('b', 127)),
        repeat('é', 64)
    ]) AS value
);

SELECT 'rows are validated together, and each row is repaired on its own';
-- Each query runs with one row per block and with all rows in one block: the two lines must be equal.
-- Consecutive slices of one text, valid and invalid: characters split across rows, empty rows.
SELECT count(), countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))), countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2)))
FROM
(
    SELECT
        toInt64(number) AS n,
        intDiv(n, 7) * 21 + intDiv((n % 7) * ((n % 7) - 1), 2) AS cum,
        substring(repeat('aé中🙂', 1000), 1 + cum, n % 7) AS s1,
        substring(repeat('aé\xFF中\xE2\x82🙂', 1000), 1 + cum, n % 7) AS s2
    FROM numbers(3000)
)
SETTINGS max_block_size = 1;
SELECT count(), countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))), countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2)))
FROM
(
    SELECT
        toInt64(number) AS n,
        intDiv(n, 7) * 21 + intDiv((n % 7) * ((n % 7) - 1), 2) AS cum,
        substring(repeat('aé中🙂', 1000), 1 + cum, n % 7) AS s1,
        substring(repeat('aé\xFF中\xE2\x82🙂', 1000), 1 + cum, n % 7) AS s2
    FROM numbers(3000)
)
SETTINGS max_block_size = 65505;
-- Short valid rows with an invalid row in the middle, a continuation byte first, a truncated last row, an invalid row every 67 rows.
SELECT
    count(),
    countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))),
    countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2))),
    countIf(NOT isValidUTF8(s3)), sum(cityHash64(n, toValidUTF8(s3))),
    countIf(NOT isValidUTF8(s4)), sum(cityHash64(n, toValidUTF8(s4)))
FROM
(
    SELECT
        number AS n,
        if(n = 1500, '\xFF', toString(n)) AS s1,
        if(n = 0, '\x80', toString(n)) AS s2,
        if(n = 2999, '\xE2', toString(n)) AS s3,
        if(n % 67 = 0, '\xFF', toString(n)) AS s4
    FROM numbers(3000)
)
SETTINGS max_block_size = 1;
SELECT
    count(),
    countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))),
    countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2))),
    countIf(NOT isValidUTF8(s3)), sum(cityHash64(n, toValidUTF8(s3))),
    countIf(NOT isValidUTF8(s4)), sum(cityHash64(n, toValidUTF8(s4)))
FROM
(
    SELECT
        number AS n,
        if(n = 1500, '\xFF', toString(n)) AS s1,
        if(n = 0, '\x80', toString(n)) AS s2,
        if(n = 2999, '\xE2', toString(n)) AS s3,
        if(n % 67 = 0, '\xFF', toString(n)) AS s4
    FROM numbers(3000)
)
SETTINGS max_block_size = 65505;
-- Rows around and under 128 bytes on average.
SELECT count(), countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))), countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2)))
FROM
(
    SELECT
        number AS n,
        substring(repeat('aé中文🙂\xF0\x9F', 300), 1 + (n * 37) % 1000, 120 + n % 17) AS s1,
        substring(repeat('aé中文🙂\xF0\x9F', 300), 1 + (n * 37) % 1000, 100 + n % 17) AS s2
    FROM numbers(2000)
)
SETTINGS max_block_size = 1;
SELECT count(), countIf(NOT isValidUTF8(s1)), sum(cityHash64(n, toValidUTF8(s1))), countIf(NOT isValidUTF8(s2)), sum(cityHash64(n, toValidUTF8(s2)))
FROM
(
    SELECT
        number AS n,
        substring(repeat('aé中文🙂\xF0\x9F', 300), 1 + (n * 37) % 1000, 120 + n % 17) AS s1,
        substring(repeat('aé中文🙂\xF0\x9F', 300), 1 + (n * 37) % 1000, 100 + n % 17) AS s2
    FROM numbers(2000)
)
SETTINGS max_block_size = 65505;
