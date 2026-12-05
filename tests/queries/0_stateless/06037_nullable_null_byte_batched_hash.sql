-- Any nonzero byte of the null map means NULL, also in the batched 128-bit hashing of composite keys (`Hash128ManyRows`),
-- which must agree with `ColumnNullable::updateHashWithValue`. The `if` below gives the null map bytes 2, 1 and 2.

SELECT count()
FROM numbers(1) AS l
INNER JOIN numbers(1) AS r
ON tuple(if(toUInt8(l.number + 2), NULL, l.number), 'x') = tuple(if(toUInt8(r.number + 2), NULL, r.number), 'x')
SETTINGS join_algorithm = 'hash', compile_expressions = 0;

SELECT uniqExact(tuple(if(number % 3, NULL, number), 'x'))
FROM numbers(3)
SETTINGS optimize_uniq_exact_radix_partitioning = 1, compile_expressions = 0;

SELECT uniqExact(tuple(if(number % 3, NULL, number), 'x'))
FROM numbers(3)
SETTINGS optimize_uniq_exact_radix_partitioning = 0, compile_expressions = 0;

SELECT k, count()
FROM numbers(6)
GROUP BY tuple(if(number % 3, NULL, number % 2), 'x') AS k
ORDER BY k
SETTINGS compile_expressions = 0;
