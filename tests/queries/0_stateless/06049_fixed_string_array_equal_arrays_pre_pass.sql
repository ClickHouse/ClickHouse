-- Arrays of `String` and `FixedString` that are equal after the cast with the trailing zero bytes stripped are
-- decided as equal at once; the other rows are compared element by element, zero-padded.

-- `arrayResize` pads a `String` with '' and a `FixedString` with zero bytes: equal zero-padded.
SELECT countIf(arrayResize([toString(number % 2)], 100) = arrayResize([toFixedString('0', 1)], 100)) FROM numbers(10);
SELECT countIf(arrayResize([toString(number % 2)], 100) != arrayResize([toFixedString('0', 1)], 100)) FROM numbers(10);
SELECT countIf(arrayResize([toString(number % 2)], 100) <= arrayResize([toFixedString('0', 1)], 100)) FROM numbers(10);
SELECT countIf(arrayResize([toString(number % 2)], 100) < arrayResize([toFixedString('0', 1)], 100)) FROM numbers(10);
SELECT countIf(arrayResize([toString(number % 2)], 100) >= arrayResize([toFixedString('0', 1)], 100)) FROM numbers(10);

-- Equal only zero-padded, or not at all.
SELECT ['a'] = [toFixedString('a', 2)], ['a\0'] = [toFixedString('a', 2)], ['a\0\0'] = [toFixedString('a', 2)], ['b'] = [toFixedString('a', 2)];
SELECT [materialize('a')] < [toFixedString('a', 2)], [materialize('a')] <= [toFixedString('a', 2)], [materialize('a'), 'b'] > [toFixedString('a', 2)];

-- NULLs and tuples.
SELECT [NULL, materialize('a')] = [NULL, toFixedString('a', 2)], [NULL, materialize('a')] = [toFixedString('a', 2), NULL];
SELECT [tuple(materialize('a'), NULL)] = [tuple(toFixedString('a', 3), NULL)], [tuple(materialize('a'), 'b')] = [tuple(toFixedString('a', 3), toFixedString('c', 1))];
SELECT [toLowCardinality(materialize('x'))] = [toFixedString('x', 4)], isNotDistinctFrom([materialize('x')], [toFixedString('x', 4)]);
