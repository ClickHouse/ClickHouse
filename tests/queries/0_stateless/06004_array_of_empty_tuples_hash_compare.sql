-- An empty tuple holds no data, so an array can hold trillions of them in no memory.
-- Hashing, comparing and sizing such arrays must not visit every element.

-- The queries over such arrays disable the server-side AST fuzzer (`ast_fuzzer_runs = 0`):
-- the Stress test wraps every query with it, and it mutates them into functions such as
-- `arrayUnion` that process every element and do not stop on KILL QUERY.

-- The plan optimizer hashes the constant returned by the scalar subquery.
WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten((SELECT replicate(a, arrayWithConstant(65537 + z, tuple())))) AS c
SELECT length(c), c[number] FROM numbers(1)
SETTINGS ast_fuzzer_runs = 0;

WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple(tuple())) AS a,
     arrayFlatten((SELECT replicate(a, arrayWithConstant(65537 + z, tuple())))) AS c
SELECT length(c), c[number] FROM numbers(1)
SETTINGS ast_fuzzer_runs = 0;

-- The join of the decorrelated subquery sums the sizes of the rows it outputs.
WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten((SELECT replicate(a, arrayWithConstant(65537 + z, tuple())))) AS c
SELECT length(c), c[number] FROM numbers(1)
SETTINGS joined_block_split_single_row = 1, ast_fuzzer_runs = 0;

-- byteSize sizes each row of the array directly.
WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b
SELECT byteSize(b), byteSize(arrayWithConstant(3 + z, tuple())), byteSize(arrayWithConstant(3 + z, tuple(tuple())))
FROM numbers(1)
SETTINGS ast_fuzzer_runs = 0;

WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b
SELECT uniq(b), uniqExact(b) FROM numbers(2)
SETTINGS ast_fuzzer_runs = 0;

WITH toUInt64(ignore(number)) AS z,
     arrayWithConstant(42007935 + z, tuple()) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(65537 + z, tuple()))) AS b,
     arrayFlatten(replicate(a, arrayWithConstant(65536 + 1 + z, tuple()))) AS same,
     arrayFlatten(replicate(a, arrayWithConstant(65536 + z, tuple()))) AS shorter
SELECT b = same, b < same, b = shorter, b < shorter, b > shorter FROM numbers(2)
SETTINGS ast_fuzzer_runs = 0;

-- Elements of `Nothing` hold no data either.
WITH toUInt64(ignore(number)) AS z,
     arrayFlatten(replicate(arrayResize(CAST([] AS Array(Nothing)), 65537 + z), arrayWithConstant(65537 + z, tuple()))) AS a,
     arrayFlatten(replicate(a, arrayWithConstant(641 + z, tuple()))) AS b,
     arrayFlatten(replicate(a, arrayWithConstant(640 + 1 + z, tuple()))) AS same,
     arrayFlatten(replicate(a, arrayWithConstant(640 + z, tuple()))) AS shorter
SELECT min(length(b)), uniqExact(b), max(byteSize(b)), min(b = same), min(b > shorter) FROM numbers(2)
SETTINGS ast_fuzzer_runs = 0;

SELECT
    arrayResize(CAST([] AS Array(Nothing)), 5) = arrayResize(CAST([] AS Array(Nothing)), 5),
    arrayResize(CAST([] AS Array(Nothing)), 5) < arrayResize(CAST([] AS Array(Nothing)), 6),
    uniqExact(arrayResize(CAST([] AS Array(Nothing)), number))
FROM numbers(8);
