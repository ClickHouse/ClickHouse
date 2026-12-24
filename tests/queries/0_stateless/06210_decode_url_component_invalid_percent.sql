-- A '%' that does not start a valid escape is kept, and decoding continues from the next byte.

SELECT format('[{}] [{}] [{}]', decodeURLComponent('%%20'), decodeURLComponent('%1%20'), decodeURLFormComponent('%+a'));
SELECT format('[{}] [{}] [{}]', decodeURLComponent('%G%41'), decodeURLComponent('%4%41'), decodeURLComponent('%zz%41'));
SELECT format('[{}] [{}] [{}]', decodeURLFormComponent('%%2B+'), decodeURLFormComponent('a%+'), decodeURLFormComponent('%+'));

-- Unchanged: an incomplete escape is copied as is, and decodeURLComponent keeps '+'.
SELECT format('[{}] [{}] [{}] [{}]', decodeURLComponent('%D%9'), decodeURLComponent('a%2'), decodeURLComponent('%'), decodeURLComponent('%+a'));

-- Several rows of a non-constant column.
SELECT format('[{}] [{}] [{}]', s, decodeURLComponent(s), decodeURLFormComponent(s))
FROM (SELECT arrayJoin(['%%20', '%1%20', 'x%%41%+y', 'ok%20', '%']) AS s);

-- Long strings.
SELECT decodeURLComponent(repeat('%%41', 100)) = repeat('%A', 100);
SELECT decodeURLComponent(repeat('a', 100) || '%%20' || repeat('b', 100)) = repeat('a', 100) || '% ' || repeat('b', 100);

-- Every '%' followed by two hex digits is decoded (3 bytes to 1), any other byte is copied.
SELECT
    countIf(length(decodeURLComponent(s)) != length(s) - 2 * countMatches(s, '%[0-9A-Fa-f]{2}')),
    countIf(length(decodeURLFormComponent(s)) != length(s) - 2 * countMatches(s, '%[0-9A-Fa-f]{2}'))
FROM (SELECT arrayStringConcat(arrayMap(i -> substring('%%+4G1aF', 1 + cityHash64(number, i) % 8, 1), range(12))) AS s FROM numbers(10000));
