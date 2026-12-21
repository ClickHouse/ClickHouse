-- The 512-bit types in text formats, in `RowBinary` and `Native`, and inside `Dynamic`, `Variant` and `JSON`.

SET engine_file_truncate_on_insert = 1;

DROP TABLE IF EXISTS t_wide_formats;
CREATE TABLE t_wide_formats
(
    i Int512,
    u UInt512,
    d Decimal(153, 100),
    n Nullable(Int512),
    a Array(UInt512),
    t Tuple(Int512, Decimal512(2)),
    m Map(String, Decimal(153, 1))
)
ENGINE = Memory;

INSERT INTO t_wide_formats VALUES
    (-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048, 13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095, '-12345678901234567890123456789012345678901234567890123.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001', NULL, [0, 13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095], (6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047, '-1.50'), {'a': 1.5}),
    (0, 0, 0, 1, [], (0, 0), {});

SELECT '-- output';
SELECT * FROM t_wide_formats ORDER BY u FORMAT TSV;
SELECT * FROM t_wide_formats ORDER BY u FORMAT CSV;
SELECT * FROM t_wide_formats ORDER BY u FORMAT Values;
SELECT '';
SELECT * FROM t_wide_formats ORDER BY u FORMAT JSONEachRow;
SELECT * FROM t_wide_formats ORDER BY u FORMAT JSONCompactEachRow SETTINGS output_format_json_quote_64bit_integers = 0, output_format_json_quote_decimals = 1;
SELECT i, d FROM t_wide_formats ORDER BY u FORMAT Vertical;
SELECT i, d FROM t_wide_formats ORDER BY u LIMIT 1 FORMAT PrettyCompactNoEscapesMonoBlock;

SELECT '-- round trips';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.tsv', TSV, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'TSV', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.tsv', TSV, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
INSERT INTO FUNCTION file(currentDatabase() || '_wide.csv', CSV, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'CSV', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.csv', CSV, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
INSERT INTO FUNCTION file(currentDatabase() || '_wide.json', JSONEachRow, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'JSONEachRow', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.json', JSONEachRow, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
INSERT INTO FUNCTION file(currentDatabase() || '_wide.values', Values, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'Values', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.values', Values, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
INSERT INTO FUNCTION file(currentDatabase() || '_wide.rowbinary', RowBinary, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'RowBinary', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.rowbinary', RowBinary, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
INSERT INTO FUNCTION file(currentDatabase() || '_wide.native', Native, 'i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), a Array(UInt512), t Tuple(Int512, Decimal512(2)), m Map(String, Decimal(153, 1))') SELECT * FROM t_wide_formats;
SELECT 'Native', (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.native', Native) ORDER BY u)) = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM t_wide_formats ORDER BY u));
DESCRIBE file(currentDatabase() || '_wide.native', Native);

SELECT '-- the types in a binary header';
INSERT INTO FUNCTION file(currentDatabase() || '_wide_types.rowbinary', RowBinaryWithNamesAndTypes) SELECT i, u, d, a FROM t_wide_formats SETTINGS output_format_binary_encode_types_in_binary_format = 1;
DESCRIBE file(currentDatabase() || '_wide_types.rowbinary', RowBinaryWithNamesAndTypes) SETTINGS input_format_binary_decode_types_in_binary_format = 1;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide_types.rowbinary', RowBinaryWithNamesAndTypes) ORDER BY u SETTINGS input_format_binary_decode_types_in_binary_format = 1)) = (SELECT groupArray((i, u, d, a)) FROM (SELECT * FROM t_wide_formats ORDER BY u));

SELECT '-- parsing';
SELECT * FROM format(TSV, 'i Int512, u UInt512, d Decimal(153, 3)', '-5\t5\t1.5\n+7\t007\t-0.001\n');
SELECT * FROM format(CSV, 'i Int512, d Decimal512(1)', '"-5",1e2\n');
SELECT * FROM format(JSONEachRow, 'i Int512, u UInt512, d Decimal(153, 3)', '{"i": "-5", "u": 5, "d": "1.5"} {"i": -7, "u": "7", "d": -0.001}');
SELECT * FROM format(TSV, 'i Int512', 'x'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(TSV, 'd Decimal(153, 3)', '9999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999'); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- Dynamic, Variant and JSON';
SELECT x, dynamicType(x) FROM (SELECT arrayJoin([toInt512(-5)::Dynamic, toUInt512(5)::Dynamic, toDecimal512('1.5', 100)::Dynamic, [toUInt512(1)]::Dynamic]) AS x);
INSERT INTO FUNCTION file(currentDatabase() || '_wide_dynamic.native', Native, 'x Dynamic(max_types = 1)') SELECT arrayJoin([toInt512(-5)::Dynamic, toUInt512(5)::Dynamic, toDecimal512('1.5', 100)::Dynamic, [toUInt512(1)]::Dynamic]);
SELECT x, dynamicType(x) FROM file(currentDatabase() || '_wide_dynamic.native', Native, 'x Dynamic(max_types = 1)');
SELECT CAST('5' AS Variant(Int512, String)) AS v, variantType(v), CAST(toUInt512(7) AS Variant(UInt512, Array(String))) AS w, variantType(w);
-- A text is tried as the 512-bit types right after their 256-bit counterparts.
SELECT variantType(CAST('5' AS Variant(Int512, UInt256))), variantType(CAST('5' AS Variant(UInt512, Int512))), variantType(CAST('5' AS Variant(Decimal32(1), UInt512))),
    variantType(CAST('1.5' AS Variant(Float64, Decimal512(3)))), variantType(CAST('1.5' AS Variant(Decimal512(3), Decimal256(3))))
SETTINGS allow_suspicious_variant_types = 1;
SELECT toTypeName(j.a), j.a, dynamicType(j.b), j.b FROM (SELECT CAST(map('a', toInt512(-1)) AS JSON(a Int512)) AS j) SETTINGS enable_analyzer = 1;

SELECT '-- literals in type names and in formatted queries';
SELECT toTypeName(groupArrayInsertAtState(toInt512(7), 3)(toInt512(1), 0));
SELECT finalizeAggregation(CAST(groupArrayInsertAtState(toInt512(7), 3)(toInt512(1), 0), 'AggregateFunction(groupArrayInsertAt(\'7\'::Int512, 3), Int512, UInt8)'));
SELECT formatQuery('SELECT CAST(1 AS Int512), 2::UInt512, CAST(1.5 AS Decimal512(3)), CAST(x AS Decimal(153, 3))');
EXPLAIN SYNTAX SELECT toInt512(1) + 6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047::Int512;

DROP TABLE t_wide_formats;
