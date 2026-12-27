SET enable_nullable_tuple_type = 1;
WITH CAST(tuple('a', 'a'), 'Nullable(Tuple(FixedString(5), Enum8(\'a\' = 1)))') AS t
SELECT hex(ifNull(t, tuple('b', 'b')).1), hex(coalesce(t, tuple('b', 'b')).1);
SELECT hex(ifNull(t, tuple('b', 'b')).1), hex(coalesce(t, tuple('b', 'b')).1)
FROM (SELECT CAST(if(number = 1, tuple('a', 'a'), NULL), 'Nullable(Tuple(FixedString(5), Enum8(\'a\' = 1)))') AS t FROM numbers(2))
ORDER BY t NULLS LAST;
