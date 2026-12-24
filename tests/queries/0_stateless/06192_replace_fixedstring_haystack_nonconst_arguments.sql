-- https://github.com/ClickHouse/ClickHouse/issues/142370
-- All arguments constant.
SELECT replaceAll(toFixedString('abcb', 4), 'b', 'x'), replaceOne(toFixedString('abcb', 4), 'b', 'x'),
       replaceRegexpAll(toFixedString('abcb', 4), 'b', 'x'), replaceRegexpOne(toFixedString('abcb', 4), 'b', 'x');

-- A non-constant pattern or replacement, with a constant or a non-constant haystack.
SELECT replaceAll(materialize(toFixedString('abcb', 4)), materialize('b'), 'x'),
       replaceOne(materialize(toFixedString('abcb', 4)), 'b', materialize('x')),
       replaceRegexpAll(toFixedString('abcb', 4), materialize('b'), materialize('x')),
       replaceRegexpOne(toFixedString('abcb', 4), materialize('b'), 'x');

-- The zero padding of a row is processed and returned, as with a constant pattern and replacement.
SELECT hex(replaceAll(toFixedString('ab', 4), 'b', 'x')), hex(replaceAll(materialize(toFixedString('ab', 4)), 'b', 'x')),
       hex(replaceAll(materialize(toFixedString('ab', 4)), materialize('b'), 'x')),
       hex(replaceRegexpAll(materialize(toFixedString('ab', 4)), materialize('$'), 'Z')),
       hex(replaceRegexpAll(materialize(toFixedString('ab', 4)), '$', 'Z'));

-- Per-row patterns and replacements.
SELECT s, p, r, replaceAll(s, p, r), replaceOne(s, p, r), replaceRegexpAll(s, p, r), replaceRegexpOne(s, p, r)
FROM values('s FixedString(5), p String, r String', ('hello', 'l', 'L'), ('world', 'o', ''), ('aaaaa', 'a', 'b'), ('abc', 'c', 'xyz'), ('hello', '', 'x'))
ORDER BY s, p;
