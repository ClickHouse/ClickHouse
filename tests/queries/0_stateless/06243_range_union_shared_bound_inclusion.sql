-- `numbers()` does not filter rows: it reads exactly the value ranges that
-- `KeyCondition::extractPlainRanges` extracts from the WHERE condition, and for an `OR` those
-- ranges are the union that `Range::unionWith` builds from the ranges of the two operands. When
-- both operands bound the same side at the same value and only one of them includes that value,
-- the union must keep the bound that covers more values; when the two bounds differ, it must keep
-- the outer one. Every case below is chosen so that its rows change if the union keeps the wrong
-- bound.
-- Every case is followed by the row-by-row evaluation of the same condition, which is a plain
-- expression and does not use the extracted ranges, so the two results must agree.
-- Expected behaviour: docs/reference/functions/table-functions/numbers.mdx -- `numbers(N, M)`
-- returns the integers `N` .. `N + M - 1`, and a WHERE condition selects those of them that
-- satisfy it.

-- (-inf, 0] and (-inf, 0) share the right bound and only the first one includes it, so the
-- union is (-inf, 0] and keeps the row 0; the excluding bound would return no row at all.
SELECT 'shared right bound, included by the left operand';
SELECT number FROM numbers(5) WHERE number <= 0 OR number < 0 ORDER BY number;
SELECT number, number <= 0 OR number < 0 FROM numbers(5) ORDER BY number;

-- (-inf, 3] and [1, +inf) have different right bounds, so the union keeps the outer one and
-- covers every row; the inner bound 3 would lose the row 4.
SELECT 'right bound of the left operand is the inner one';
SELECT number FROM numbers(5) WHERE number <= 3 OR number >= 1 ORDER BY number;
SELECT number, number <= 3 OR number >= 1 FROM numbers(5) ORDER BY number;

-- [2, +inf) and [2, 2] share the left bound, which both operands include, so the union is
-- [2, +inf); the inner right bound 2 would lose the rows 3 and 4. The second operand is an
-- equality, so the two operands have no common conjunct and the condition reaches the range
-- extraction as an `OR` of two ranges.
SELECT 'shared left bound, included by both operands';
SELECT number FROM numbers(5) WHERE number >= 2 OR number = 2 ORDER BY number;
SELECT number, number >= 2 OR number = 2 FROM numbers(5) ORDER BY number;

-- (18446744073709551615, +inf) and [18446744073709551614, +inf) have different left bounds, so
-- the union keeps the outer one and covers the two largest values of UInt64; the inner bound
-- would return no row, because no UInt64 value is above the maximum.
SELECT 'left bound of the left operand is the inner one';
SELECT number FROM numbers(18446744073709551613, 3)
WHERE number > 18446744073709551615 OR number >= 18446744073709551614
ORDER BY number;
SELECT number, number > 18446744073709551615 OR number >= 18446744073709551614
FROM numbers(18446744073709551613, 3) ORDER BY number;

-- (18446744073709551615, +inf) and [18446744073709551615, +inf) share the left bound and only the
-- second one includes it. An excluded bound at the maximum of the type stays excluded, because it
-- has no next value to be closed on. The union includes the bound.
SELECT 'shared left bound, included by the right operand';
SELECT number FROM numbers(18446744073709551613, 3)
WHERE number > 18446744073709551615 OR number >= 18446744073709551615
ORDER BY number;
SELECT number, number > 18446744073709551615 OR number >= 18446744073709551615
FROM numbers(18446744073709551613, 3) ORDER BY number;

-- The same two ranges in the other order.
SELECT 'shared left bound, included by the left operand';
SELECT number FROM numbers(18446744073709551613, 3)
WHERE number >= 18446744073709551615 OR number > 18446744073709551615
ORDER BY number;
SELECT number, number >= 18446744073709551615 OR number > 18446744073709551615
FROM numbers(18446744073709551613, 3) ORDER BY number;

-- The maximum of Int64 has no next value in its own type either, although UInt64 continues above it.
SELECT 'shared left bound at the maximum of Int64';
SELECT number FROM numbers(9223372036854775806, 3)
WHERE number > toInt64(9223372036854775807) OR number >= toInt64(9223372036854775807)
ORDER BY number;
SELECT number, number > toInt64(9223372036854775807) OR number >= toInt64(9223372036854775807)
FROM numbers(9223372036854775806, 3) ORDER BY number;

-- `numbers` also intersects every extracted range with its own range of values, here
-- [9223372036854775807, 9223372036854775809]. It shares the left bound with the range
-- (9223372036854775807, +inf) of the condition, which excludes the bound, so the intersection
-- must exclude it too. Otherwise the row 9223372036854775807 is read from both ranges of the `OR`.
SELECT 'intersection with a shared left bound, excluded by the condition';
SELECT count() FROM numbers(9223372036854775807, 3)
WHERE number <= toInt64(9223372036854775807) OR number > toInt64(9223372036854775807);
SELECT number, number <= toInt64(9223372036854775807) OR number > toInt64(9223372036854775807)
FROM numbers(9223372036854775807, 3) ORDER BY number;

-- With `LIMIT 1` only the first row of the intersection is read, so it must satisfy the condition.
SELECT 'the same intersection with LIMIT';
SELECT number FROM numbers(9223372036854775807, 3) WHERE number > toInt64(9223372036854775807) LIMIT 1;
SELECT number, number > toInt64(9223372036854775807) FROM numbers(9223372036854775807, 3) ORDER BY number;
