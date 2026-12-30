-- An empty tuple is serialized as no bytes, so an array of trillions of them is written as just its size.
-- The queries that build such arrays disable the server-side AST fuzzer of the Stress test (`ast_fuzzer_runs = 0`):
-- its mutations of them do trillions of operations at plan time and do not stop on KILL QUERY.

-- RowBinary: the same bytes as for a short array.
WITH toUInt64(ignore(number)) AS z,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple()), arrayWithConstant(65537 + z, tuple()))) AS b,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple(tuple())), arrayWithConstant(65537 + z, tuple()))) AS bb
SELECT hex(formatRowNoNewline('RowBinary', b)), hex(formatRowNoNewline('RowBinary', bb)),
       hex(formatRowNoNewline('RowBinary', arrayWithConstant(3 + z, tuple()))),
       hex(formatRowNoNewline('RowBinary', [tuple(tuple()), tuple(tuple())]))
FROM numbers(1)
SETTINGS ast_fuzzer_runs = 0;

-- Hashing a Variant serializes its value.
WITH toUInt64(ignore(number)) AS z,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple()), arrayWithConstant(65537 + z, tuple()))) AS b
SELECT sipHash64(b::Variant(Array(Tuple()), UInt8)), sipHash64(arrayWithConstant(15 + z, tuple())::Variant(Array(Tuple()), UInt8))
FROM numbers(1)
SETTINGS ast_fuzzer_runs = 0;

-- Reading: the elements take no bytes in the input, so 5 bytes declare 2^30 of them.
SELECT count(), sum(length(a)), sum(length(b)), sum(length(m))
FROM format('RowBinary', 'a Array(Tuple()), b Array(Tuple(Tuple(), Tuple())), m Map(Tuple(), Tuple())', unhex(repeat('8080808004', 3000)))
SETTINGS ast_fuzzer_runs = 0;

-- `arrayMap` reads the elements themselves, the size of an array and its text do not depend on them.
SELECT a, b, m, x,
       arrayMap(e -> toString(e), a), arrayMap(e -> toString(e), b), arrayMap((k, v) -> toString((k, v)), mapKeys(m), mapValues(m))
FROM format('RowBinary', 'a Array(Tuple()), b Array(Tuple(Tuple(), Tuple())), m Map(Tuple(), Tuple()), x UInt8', unhex('000000050101010603020207'));

-- Elements of type Nothing are still not serializable.
SELECT formatRowNoNewline('RowBinary', arrayResize(CAST([] AS Array(Nothing)), 3)); -- { serverError NOT_IMPLEMENTED }
