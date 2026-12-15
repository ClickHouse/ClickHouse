-- One-element tuple rows of an inferred structure are rows, like tuples of more elements (issue #142086).
SELECT * FROM values(tuple(1), tuple(2));
SELECT c1, toTypeName(c1) FROM values(tuple('a'), tuple('b'));
SELECT c1, toTypeName(c1) FROM values(tuple(1), tuple(NULL));
SELECT c1, toTypeName(c1) FROM values(tuple(1), 2.5);
SELECT c1, toTypeName(c1) FROM values(tuple(tuple(1)), tuple(tuple(2)));
SELECT * FROM (VALUES (tuple(1)), (tuple(2))) AS t(x);

-- Unchanged: an explicit structure takes the tuple as the column's value, and tuples of more elements are rows.
SELECT x, toTypeName(x) FROM values('x Tuple(UInt8)', tuple(1), tuple(2));
SELECT * FROM values(tuple(1, 'a'), tuple(2, 'b'));
