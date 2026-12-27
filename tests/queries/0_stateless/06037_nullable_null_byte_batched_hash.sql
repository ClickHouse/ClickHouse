-- The batched 128-bit hashing of composite keys (`Hash128ManyRows`) must agree with `ColumnNullable::updateHashWithValue`
-- also for the null map bytes other than 1, otherwise the prebuilt hash join keys are rejected.
-- The `if` below gives the null map byte 2.

SELECT count()
FROM numbers(1) AS l
INNER JOIN numbers(1) AS r
ON tuple(if(toUInt8(l.number + 2), NULL, l.number), 'x') = tuple(if(toUInt8(r.number + 2), NULL, r.number), 'x')
SETTINGS join_algorithm = 'hash', compile_expressions = 0;
