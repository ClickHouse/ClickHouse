-- A row can end in a cut UTF-8 character. The case-insensitive UTF-8 search must still find a match right after it, in the next row or in the same one.
-- `arrayMap` puts all elements of an array into one block.

-- The next row starts with the needle, the cut character lacks 1, 2, 1 and 3 bytes.
SELECT arrayMap(x -> x ILIKE '%bza%', ['caf\xC3', 'bza']), arrayMap(x -> x ILIKE '%bza%', ['caf\xE2', 'bza']), arrayMap(x -> x ILIKE '%bza%', ['caf\xE2\x82', 'bza']), arrayMap(x -> x ILIKE '%bza%', ['caf\xF0', 'bza']);
SELECT arrayMap(x -> positionCaseInsensitiveUTF8(x, 'bza'), ['caf\xC3', 'bza', 'bza']), arrayMap(x -> countSubstringsCaseInsensitiveUTF8(x, 'bza'), ['caf\xC3', 'bza', 'bza']);

-- The byte of the cut character is also the first byte of the needle, and the block is long enough for the vectorized loop.
SELECT arrayMap(x -> x ILIKE '%ящик%', [left('дверь я', 12), 'ящик', repeat('x', 100)]), arrayMap(x -> positionCaseInsensitiveUTF8(x, 'ящик'), [left('дверь я', 12), 'ящик', repeat('x', 100)]);

-- `ⱥ` has 3 bytes and `Ⱥ` has 2, such a needle takes the scalar loop.
SELECT arrayMap(x -> x ILIKE '%ⱥz%', ['caf\xC3', 'ⱥz']), arrayMap(x -> positionCaseInsensitiveUTF8(x, 'ⱥz'), ['caf\xC3', 'ⱥz']);

-- FixedString rows, and a pattern that is a regular expression with a required substring.
SELECT arrayMap(x -> x ILIKE '%bza%', [toFixedString('ca\xC3', 3), toFixedString('bza', 3)]), arrayMap(x -> x ILIKE '%bza_c%', ['caf\xC3', 'bzaqc']);

-- The search runs over the dictionary of a LowCardinality column.
SELECT countIf(s ILIKE '%error%'), countIf(s LIKE '%error%') FROM (SELECT toLowCardinality(if(number % 2 = 0, left('café', 4), 'error')) AS s FROM numbers(10));

-- The same row: constant and column arguments, then the case-sensitive function.
WITH 'caf\xC3bza' AS h, 'bza' AS n
SELECT positionCaseInsensitiveUTF8(h, n), positionCaseInsensitiveUTF8(materialize(h), n), positionCaseInsensitiveUTF8(materialize(h), materialize(n)), positionCaseInsensitiveUTF8(h, materialize(n)), multiSearchAnyCaseInsensitiveUTF8(h, [n]), positionUTF8(h, n);
