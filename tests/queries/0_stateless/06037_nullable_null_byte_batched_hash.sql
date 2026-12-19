-- The batched 128-bit hashing of composite keys (`Hash128ManyRows`) must agree with `ColumnNullable::updateHashWithValue`
-- also for the null map bytes other than 1, otherwise the prebuilt hash join keys are rejected.
-- Native input keeps the null map byte 2 of the single NULL row.

SELECT count()
FROM (SELECT n FROM format(Native, concat('\x01\x01', '\x01n\x10Nullable(UInt64)', '\x02', '\x00\x00\x00\x00\x00\x00\x00\x00'))) AS l
INNER JOIN (SELECT n FROM format(Native, concat('\x01\x01', '\x01n\x10Nullable(UInt64)', '\x02', '\x00\x00\x00\x00\x00\x00\x00\x00'))) AS r
ON tuple(l.n, 'x') = tuple(r.n, 'x')
SETTINGS join_algorithm = 'hash', compile_expressions = 0;
