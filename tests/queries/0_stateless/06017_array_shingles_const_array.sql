SELECT arrayShingles([1, 2, 3], number + 1) FROM numbers(3);
SELECT arrayShingles([1, 2, 3], toUInt128(number + 1)) FROM numbers(3);
SELECT arrayShingles(['ab', 'c', 'de'], toInt256(number + 1)) FROM numbers(3);
SELECT arrayShingles([toLowCardinality('a'), toLowCardinality('b')], number + 1) FROM numbers(2);
SELECT arrayShingles([1, 2, 3], materialize(4)); -- { serverError BAD_ARGUMENTS }
