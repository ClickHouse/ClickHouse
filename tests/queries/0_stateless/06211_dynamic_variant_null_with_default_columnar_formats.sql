-- Tags: no-fasttest
-- Tag no-fasttest: ORC is not built in the fast test.

-- A NULL of a Nullable column of a Native, Parquet, ORC or Arrow file is stored as NULL in a Dynamic or Variant column
-- with a DEFAULT, as INSERT SELECT stores it. A NULL into a non-Nullable column still gets its DEFAULT.

SET engine_file_truncate_on_insert = 1;
SET input_format_null_as_default = 1;
SET input_format_defaults_for_omitted_fields = 1;
SET input_format_skip_unknown_fields = 1;

DROP TABLE IF EXISTS src_06211;
CREATE TABLE src_06211
(
    id Int32, x Nullable(Int64), v Nullable(String), n Nullable(Int32),
    lc LowCardinality(Nullable(String)), lcv LowCardinality(Nullable(String)),
    a Array(Nullable(Int64)), t Tuple(e Nullable(Int64)), m Map(String, Nullable(Int64))
) ENGINE = Memory;
INSERT INTO src_06211 VALUES
    (0, 0, 's', 0, 'l', 'l', [0], tuple(0), map('k', 0)),
    (1, NULL, NULL, NULL, NULL, NULL, [NULL, 1], tuple(NULL), map('k', NULL)),
    (2, 2, 's', 2, 'l', 'l', [2], tuple(2), map('k', 2));

INSERT INTO FUNCTION file(currentDatabase() || '_06211.native', Native) SELECT * FROM src_06211;
INSERT INTO FUNCTION file(currentDatabase() || '_06211.parquet', Parquet) SELECT * FROM src_06211;
INSERT INTO FUNCTION file(currentDatabase() || '_06211.orc', ORC) SELECT * FROM src_06211;
-- Dictionary-encoded ORC strings are read as LowCardinality(Nullable(String)).
INSERT INTO FUNCTION file(currentDatabase() || '_06211_dict.orc', ORC) SELECT id, lc, lcv FROM src_06211
    SETTINGS output_format_orc_dictionary_key_size_threshold = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06211.arrow', Arrow) SELECT * FROM src_06211
    SETTINGS output_format_arrow_low_cardinality_as_dictionary = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06211.arrowstream', ArrowStream) SELECT * FROM src_06211
    SETTINGS output_format_arrow_low_cardinality_as_dictionary = 1;

SELECT 'Native', id, x, dynamicType(x), v, variantType(v), n, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211.native', Native, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'Native null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06211.native', Native, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'Native nested', id, a, t, m
FROM file(currentDatabase() || '_06211.native', Native, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id;
SELECT 'Native nested null_as_default = 0', id, a, t, m
FROM file(currentDatabase() || '_06211.native', Native, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'Parquet', id, x, dynamicType(x), v, variantType(v), n, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'Parquet null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'Parquet nested', id, a, t, m
FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id;
SELECT 'Parquet nested null_as_default = 0', id, a, t, m
FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'ORC', id, x, dynamicType(x), v, variantType(v), n, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211.orc', ORC, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'ORC null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06211.orc', ORC, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'ORC nested', id, a, t, m
FROM file(currentDatabase() || '_06211.orc', ORC, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id;
SELECT 'ORC nested null_as_default = 0', id, a, t, m
FROM file(currentDatabase() || '_06211.orc', ORC, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'Arrow', id, x, dynamicType(x), v, variantType(v), n, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211.arrow', Arrow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'Arrow null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06211.arrow', Arrow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'Arrow nested', id, a, t, m
FROM file(currentDatabase() || '_06211.arrow', Arrow, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id;
SELECT 'Arrow nested null_as_default = 0', id, a, t, m
FROM file(currentDatabase() || '_06211.arrow', Arrow, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'ArrowStream', id, x, dynamicType(x), v, variantType(v), n, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211.arrowstream', ArrowStream, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'ArrowStream null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06211.arrowstream', ArrowStream, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'ArrowStream nested', id, a, t, m
FROM file(currentDatabase() || '_06211.arrowstream', ArrowStream, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id;
SELECT 'ArrowStream nested null_as_default = 0', id, a, t, m
FROM file(currentDatabase() || '_06211.arrowstream', ArrowStream, 'id Int32, a Array(Dynamic), t Tuple(e Dynamic), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'ORC dictionary', id, lc, dynamicType(lc), lcv, variantType(lcv)
FROM file(currentDatabase() || '_06211_dict.orc', ORC, 'id Int32, lc Dynamic DEFAULT \'dl\', lcv Variant(String, Int64) DEFAULT \'dv\'')
ORDER BY id;
SELECT 'Parquet IS NULL', count() FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, x Dynamic DEFAULT 42') WHERE x IS NULL;
SELECT 'Parquet IS NULL without push-down', count()
FROM file(currentDatabase() || '_06211.parquet', Parquet, 'id Int32, x Dynamic DEFAULT 42') WHERE x IS NULL
SETTINGS input_format_parquet_filter_push_down = 0, input_format_parquet_bloom_filter_push_down = 0, input_format_parquet_page_filter_push_down = 0;
-- A required field, and an optional field without NULLs.
INSERT INTO FUNCTION file(currentDatabase() || '_06211_no_nulls.parquet', Parquet) SELECT number::Int64 AS r, toNullable(number::Int64) AS o FROM numbers(3);
SELECT 'Parquet no NULLs', r, dynamicType(r), o, variantType(o)
FROM file(currentDatabase() || '_06211_no_nulls.parquet', Parquet, 'r Dynamic DEFAULT 42, o Variant(Int64, String) DEFAULT \'d\'')
ORDER BY r::Int64;

-- A NativeWithDefaults block of 2 rows: `x` and `v` are NULL in row 1 and take the default in row 2 (defaults mask).
SELECT 'NativeWithDefaults decoded', id, x, v
FROM format(NativeWithDefaults, 'id UInt32, x Nullable(Int64) DEFAULT 5, v Nullable(String) DEFAULT \'q\'',
    x'03020269640655496e74333200010000000200000001780f4e756c6c61626c6528496e743634290100010100000000000000000176104e756c6c61626c6528537472696e67290100010100')
ORDER BY id;
SELECT 'NativeWithDefaults', id, x, dynamicType(x), v, variantType(v)
FROM format(NativeWithDefaults, 'id UInt32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'',
    x'03020269640655496e74333200010000000200000001780f4e756c6c61626c6528496e743634290100010100000000000000000176104e756c6c61626c6528537472696e67290100010100')
ORDER BY id;

DROP TABLE src_06211;
