-- BSON schema inference of nested fields whose type cannot be named yet: a null nested value
-- and an empty nested document/array leave the column type unknown for that row, so a later
-- row of the same blob has to supply it. Also covers both binary subtypes that mean String.
-- Expected behaviour: docs/reference/formats/BSONEachRow.mdx, table "BSON type to ClickHouse
-- type": \x03 document -> Map/Named Tuple, \x04 array -> Array/Tuple, \x05 binary with the
-- \x00 binary or \x02 old binary subtype -> String, \x0A null value -> NULL. The field layout
-- of the hex blobs below follows the BSON specification, https://bsonspec.org/spec.html.

SET input_format_parallel_parsing = 0;
SET schema_inference_make_columns_nullable = 1;

-- {"a": {}} then {"a": {"k": 42}}: the nested document of the first row is empty, so the
-- element type of the map comes from the second row.
SELECT 'document, empty in the first row';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'0d000000036100050000000000140000000361000c000000106b002a0000000000');

-- {"a": {"x": null}} then {"a": {"x": "hi"}}: the only element of the nested document is null.
SELECT 'document, first element null';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'10000000036100080000000a78000000170000000361000f000000027800030000006869000000');

-- {"a": {"x": 1, "y": null}} then {"a": {"x": 1, "y": 2}}: a later element is null.
SELECT 'document, later element null';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'170000000361000f000000107800010000000a790000001b0000000361001300000010780001000000107900020000000000');

-- {"a": []} then {"a": [5]}: the nested array of the first row is empty.
SELECT 'array, empty in the first row';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'0d000000046100050000000000140000000461000c000000103000050000000000');

-- {"a": [null, "hi"]} then {"a": ["hi"]}: the first element of the nested array is null.
SELECT 'array, first element null';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'1a000000046100120000000a3000023100030000006869000000170000000461000f000000023000030000006869000000');

-- {"a": [1, null]} then {"a": [7]}: a later element of the nested array is null.
SELECT 'array, later element null';
SELECT toTypeName(a), a FROM format(BSONEachRow, x'170000000461000f000000103000010000000a31000000140000000461000c000000103000070000000000');

-- One row with a binary field of the \x02 old binary subtype (its payload is, as the
-- specification demands, an int32 length followed by the two bytes AA BB) and a binary field
-- of the \x00 binary subtype: both are inferred as String. Only the bytes of the \x00 field
-- are asserted: the reader keeps the inner int32 length of the old subtype inside the String
-- value, which is reported as https://github.com/ClickHouse/ClickHouse/issues/143057.
SELECT 'binary, old binary subtype and binary subtype';
SELECT toTypeName(a), toTypeName(b), hex(b) FROM format(BSONEachRow, x'1c000000056100060000000202000000aabb0562000100000000cc00');
