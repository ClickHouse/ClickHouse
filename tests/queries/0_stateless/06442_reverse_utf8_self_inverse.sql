-- `reverseUTF8` moves each run of bytes that are in no UTF-8 sequence as a whole, so it is self-inverse for any bytes.

SELECT 'fixed examples';
SELECT hex(s), hex(reverseUTF8(s))
FROM values('s String',
    'a\xC3', '\xA9b', -- a sequence cut by the boundary of two rows
    '\xC3a',
    '\x80\xC3',
    '\xE2(\xA1',
    'x\xE2\x82\xACy\xE2\x82',
    '\xC3\xA9\x80z',
    'a\xFF\xFEb',
    '\xF0\x9F\x98\xF0\x9F\x98\x80',
    'a\xED\xA0\x80b', -- a surrogate is still moved as one sequence
    '\xF5\x80\x80\x80a'); -- the same above U+10FFFF

-- The result is stored and read back: `reverseUTF8(reverseUTF8(s))` in one expression could be optimized away.

SELECT 'all strings of up to 6 symbols';
DROP TABLE IF EXISTS reversed;
CREATE TABLE reversed (s String, r String) ENGINE = Memory;

INSERT INTO reversed
SELECT
    arrayStringConcat(arrayMap(i -> ['', 'a', '\x80', '\xC3', '\xE2', '\xF0', '\xFF'][intDiv(number, toUInt64(pow(7, i))) % 7 + 1], range(6))) AS s,
    reverseUTF8(s)
FROM numbers(117649);

SELECT count(), uniqExact(s), uniqExact(r), countIf(reverseUTF8(r) != s) FROM reversed;

SELECT 'random bytes';
TRUNCATE TABLE reversed;
INSERT INTO reversed SELECT s, reverseUTF8(s) FROM (SELECT randomString(number % 100) AS s FROM numbers(10000));
SELECT count(), countIf(reverseUTF8(r) != s) FROM reversed;

SELECT 'valid text';
TRUNCATE TABLE reversed;
INSERT INTO reversed SELECT s, reverseUTF8(s) FROM (SELECT randomStringUTF8(number % 30) AS s FROM numbers(10000));
SELECT
    count(),
    countIf(NOT isValidUTF8(s)),
    countIf(reverseUTF8(r) != s),
    countIf(r != arrayStringConcat(arrayReverse(arrayMap(i -> substringUTF8(s, i, 1), range(1, lengthUTF8(s) + 1)))))
FROM reversed;

SELECT 'long text, half of the rows end with a broken byte';
TRUNCATE TABLE reversed;
INSERT INTO reversed SELECT s, reverseUTF8(s) FROM (SELECT randomStringUTF8(number % 200) AS s FROM numbers(10000));
SELECT count(), countIf(reverseUTF8(concat(s, tail)) != concat(tail, r)), countIf(reverseUTF8(concat(tail, r)) != concat(s, tail))
FROM (SELECT s, r, if(cityHash64(s) % 2 = 0, '\xFF', '') AS tail FROM reversed);

SELECT 'long runs of continuation bytes, some with a cut sequence after them';
SELECT count(), max(length(run)), countIf(reverseUTF8(concat(before, run, 'я')) != concat('я', run, before))
FROM
(
    SELECT
        repeat('é', number % 40) AS before,
        concat(arrayStringConcat(arrayMap(i -> char(128 + cityHash64(number, i) % 64), range(number % 300))), if(number % 3 = 0, '\xE2\x82', '')) AS run
    FROM numbers(3000)
);

DROP TABLE reversed;
