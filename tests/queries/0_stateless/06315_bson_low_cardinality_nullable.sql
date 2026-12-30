-- BSON documents: {n: 1, s: null}, {n: 2, s: "x"}, {n: 3}.
SET input_format_defaults_for_omitted_fields = 1;

SET input_format_null_as_default = 1;

SELECT n, s
FROM format(BSONEachRow, 'n Int32, s LowCardinality(Nullable(String)) DEFAULT \'d\'',
    x'0f000000106e00010000000a73000015000000106e0002000000027300020000007800000c000000106e000300000000')
ORDER BY n;

SELECT n, s
FROM format(BSONEachRow, 'n Int32, s LowCardinality(String) DEFAULT \'d\'',
    x'0f000000106e00010000000a73000015000000106e0002000000027300020000007800000c000000106e000300000000')
ORDER BY n;

SET input_format_null_as_default = 0;

SELECT n, s
FROM format(BSONEachRow, 'n Int32, s LowCardinality(Nullable(String)) DEFAULT \'d\'',
    x'0f000000106e00010000000a73000015000000106e0002000000027300020000007800000c000000106e000300000000')
ORDER BY n;

-- BSON documents: {n: 1, a: [null, "y"]}, {n: 2, a: []}. An array element takes the same path.
SELECT n, a
FROM format(BSONEachRow, 'n Int32, a Array(LowCardinality(Nullable(String)))',
    x'20000000106e0001000000046100110000000a3000053100010000000079000014000000106e0002000000046100050000000000')
ORDER BY n;

SELECT n, s
FROM format(BSONEachRow, 'n Int32, s LowCardinality(String) DEFAULT \'d\'',
    x'0f000000106e00010000000a73000015000000106e0002000000027300020000007800000c000000106e000300000000')
ORDER BY n; -- { serverError ILLEGAL_COLUMN }
