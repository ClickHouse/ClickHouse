-- An empty tuple is serialized as no bytes, so an array of trillions of them is written as just its size.

-- RowBinary: the same bytes as for a short array.
WITH toUInt64(ignore(number)) AS z,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple()), arrayWithConstant(65537 + z, tuple()))) AS b,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple(tuple())), arrayWithConstant(65537 + z, tuple()))) AS bb
SELECT hex(formatRowNoNewline('RowBinary', b)), hex(formatRowNoNewline('RowBinary', bb)),
       hex(formatRowNoNewline('RowBinary', arrayWithConstant(3 + z, tuple()))),
       hex(formatRowNoNewline('RowBinary', [tuple(tuple()), tuple(tuple())]))
FROM numbers(1);

-- Hashing a Variant serializes its value.
WITH toUInt64(ignore(number)) AS z,
     arrayFlatten(replicate(arrayWithConstant(42007935 + z, tuple()), arrayWithConstant(65537 + z, tuple()))) AS b
SELECT sipHash64(b::Variant(Array(Tuple()), UInt8)), sipHash64(arrayWithConstant(15 + z, tuple())::Variant(Array(Tuple()), UInt8))
FROM numbers(1);

-- Elements of type Nothing are still not serializable.
SELECT formatRowNoNewline('RowBinary', arrayResize(CAST([] AS Array(Nothing)), 3)); -- { serverError NOT_IMPLEMENTED }
