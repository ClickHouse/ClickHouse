-- Tags: no-openssl-fips
-- no-openssl-fips: MD5 is not available in FIPS mode

-- `halfMD5` is the first 8 bytes of `MD5` as a big-endian number, and the hashes of several values are combined with
-- `halfMD5` of the two little-endian hashes. Every query counts the rows where the result differs from that.

CREATE FUNCTION half_md5_06427 AS s -> reinterpretAsUInt64(reverse(substring(MD5(s), 1, 8)));
CREATE FUNCTION half_md5_combine_06427 AS (a, b) -> half_md5_06427(toFixedString(reinterpretAsFixedString(a) || reinterpretAsFixedString(b), 16));

SELECT 'known value', halfMD5('abc'), halfMD5(materialize('abc'));

SELECT 'String of every length', countIf(halfMD5(s) != half_md5_06427(s))
FROM (SELECT repeat('x', number % 300) || toString(number) AS s FROM numbers(1000));

SELECT 'one long String among short ones', countIf(halfMD5(s) != half_md5_06427(s))
FROM (SELECT repeat('x', if(number % 40 = 0, 5000, number % 3)) AS s FROM numbers(1000));

SELECT 'empty String', countIf(halfMD5(s) != half_md5_06427(s)) FROM (SELECT materialize('') AS s FROM numbers(100));

SELECT 'FixedString', countIf(halfMD5(s) != half_md5_06427(s))
FROM (SELECT toFixedString(toString(number), 70) AS s FROM numbers(1000));

SELECT 'numbers',
    countIf(halfMD5(number) != half_md5_06427(reinterpretAsFixedString(number))),
    countIf(halfMD5(toUInt8(number)) != half_md5_06427(reinterpretAsFixedString(toUInt8(number)))),
    countIf(halfMD5(toInt128(number)) != half_md5_06427(reinterpretAsFixedString(toInt128(number)))),
    countIf(halfMD5(toDateTime64(number, 3, 'UTC')) != half_md5_06427(reinterpretAsFixedString(number * 1000)))
FROM numbers(1000);

SELECT 'number of rows', rows, countIf(halfMD5(toString(number)) != half_md5_06427(toString(number)))
FROM numbers(200) ARRAY JOIN [1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65] AS rows
WHERE number < rows GROUP BY rows ORDER BY rows;

SELECT 'two arguments', countIf(halfMD5(number, toString(number))
    != half_md5_combine_06427(half_md5_06427(reinterpretAsFixedString(number)), half_md5_06427(toString(number))))
FROM numbers(1000);

SELECT 'constant argument', countIf(halfMD5(number, 'abc')
    != half_md5_combine_06427(half_md5_06427(reinterpretAsFixedString(number)), half_md5_06427('abc')))
FROM numbers(1000);

SELECT 'NULL inside a Tuple', countIf(halfMD5(number, tuple(if(number % 3 = 0, NULL, number)))
    != half_md5_combine_06427(
        half_md5_06427(reinterpretAsFixedString(number)),
        if(number % 3 = 0, 0xc58ad2da03d9a871, half_md5_06427(reinterpretAsFixedString(number)))))
FROM numbers(1000);

SELECT 'Array', countIf(halfMD5(range(number, number + number % 5)) != arrayFold(
    (hash, x) -> half_md5_combine_06427(hash, half_md5_06427(reinterpretAsFixedString(x))),
    range(number, number + number % 5),
    intHash64(number % 5)))
FROM numbers(1000);

DROP FUNCTION half_md5_06427;
DROP FUNCTION half_md5_combine_06427;
