-- A JIT-compiled regular expression runs only on the rows that contain the substring every match contains,
-- found by one search over the whole column. The results must be the same as with RE2.

SET min_count_to_compile_regular_expression = 0;

DROP TABLE IF EXISTS t_prefilter;
DROP TABLE IF EXISTS t_prefilter_random;

CREATE TABLE t_prefilter (id UInt32, s String) ENGINE = MergeTree ORDER BY id;

-- Rows 5 and 6 hold `abc` only across the row boundary. Row 4 has an occurrence of `abc` that is not followed by
-- a digit before the ones that are. In rows 10 and 11, the match starts before the required substring.
INSERT INTO t_prefilter VALUES
    (1, ''),
    (2, 'abc'),
    (3, 'abc1'),
    (4, 'xabcy abc2 abc3'),
    (5, 'ab'),
    (6, 'c4'),
    (7, 'go to google.com/search'),
    (8, 'GOOGLE.COM/Maps'),
    (9, 'google.com/'),
    (10, 'user@example.com, admin@example.com'),
    (11, '@example.com'),
    (12, 'see google.com/x and google.com/y');

SELECT '-- JIT';
SET compile_regular_expressions = 1;

SELECT id, match(s, 'abc[0-9]'), notMatch(s, 'abc[0-9]'), matchCaseInsensitive(s, 'google\\.com/[a-z]+') FROM t_prefilter ORDER BY id;
SELECT id, extract(s, 'google\\.com/([a-z]+)'), extract(s, '([a-z]+)@example\\.com') FROM t_prefilter ORDER BY id;
SELECT id, extractAll(s, 'abc([0-9])'), extractAll(s, '([a-z]+)@example\\.com') FROM t_prefilter ORDER BY id;
SELECT id, replaceRegexpAll(s, 'google\\.com/([a-z]+)', '<\\1>'), replaceRegexpOne(s, 'abc[0-9]', 'N') FROM t_prefilter ORDER BY id;

SELECT '-- RE2';
SET compile_regular_expressions = 0;

SELECT id, match(s, 'abc[0-9]'), notMatch(s, 'abc[0-9]'), matchCaseInsensitive(s, 'google\\.com/[a-z]+') FROM t_prefilter ORDER BY id;
SELECT id, extract(s, 'google\\.com/([a-z]+)'), extract(s, '([a-z]+)@example\\.com') FROM t_prefilter ORDER BY id;
SELECT id, extractAll(s, 'abc([0-9])'), extractAll(s, '([a-z]+)@example\\.com') FROM t_prefilter ORDER BY id;
SELECT id, replaceRegexpAll(s, 'google\\.com/([a-z]+)', '<\\1>'), replaceRegexpOne(s, 'abc[0-9]', 'N') FROM t_prefilter ORDER BY id;

-- Strings glued from fragments of the required substrings, so that they occur rarely, often, split, and repeated.
-- With `concat('abc', s)`, every row contains the required substring, and the search for it is switched off.
CREATE TABLE t_prefilter_random (s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prefilter_random
    SELECT arrayStringConcat(arrayMap(x -> ['ab', 'c', 'abc', '1', 'x', '@', 'example', '.com', 'google', 'GOOGLE', '/', 'q'][1 + cityHash64(number, x) % 12], range(cityHash64(number) % 10)))
    FROM numbers(10000);

SELECT '-- Random strings, JIT and RE2';
SELECT
    sum(match(s, 'abc[0-9]')),
    sum(matchCaseInsensitive(s, 'google\\.com/[a-z]+')),
    sum(cityHash64(extract(s, 'google\\.com/([a-z]+)'))),
    sum(cityHash64(extract(s, '([a-z]+)@example\\.com'))),
    sum(cityHash64(extractAll(s, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(s, 'abc([0-9]+)', '<\\1>'))),
    sum(match(concat('abc', s), 'abc[0-9]')),
    sum(cityHash64(extract(concat('abc', s), 'abc([0-9]+)'))),
    sum(cityHash64(extractAll(concat('abc', s), 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(concat('abc', s), 'abc([0-9]+)', '<\\1>')))
FROM t_prefilter_random SETTINGS compile_regular_expressions = 1;

SELECT
    sum(match(s, 'abc[0-9]')),
    sum(matchCaseInsensitive(s, 'google\\.com/[a-z]+')),
    sum(cityHash64(extract(s, 'google\\.com/([a-z]+)'))),
    sum(cityHash64(extract(s, '([a-z]+)@example\\.com'))),
    sum(cityHash64(extractAll(s, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(s, 'abc([0-9]+)', '<\\1>'))),
    sum(match(concat('abc', s), 'abc[0-9]')),
    sum(cityHash64(extract(concat('abc', s), 'abc([0-9]+)'))),
    sum(cityHash64(extractAll(concat('abc', s), 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(concat('abc', s), 'abc([0-9]+)', '<\\1>')))
FROM t_prefilter_random SETTINGS compile_regular_expressions = 0;

DROP TABLE t_prefilter;
DROP TABLE t_prefilter_random;
