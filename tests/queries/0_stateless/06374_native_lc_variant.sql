INSERT INTO FUNCTION file(concat(currentDatabase(), '_06374_native_lc_variant.native'), Native)
SELECT CAST(if(number = 1, NULL, 'l'), 'LowCardinality(Nullable(String))') AS x
FROM numbers(3)
SETTINGS engine_file_truncate_on_insert = 1;

-- A dictionary value keeps its type and an explicit NULL must not become the column default.
SELECT x, variantType(x)
FROM file(concat(currentDatabase(), '_06374_native_lc_variant.native'), Native, 'x Variant(LowCardinality(String), Int64) DEFAULT toInt64(42)')
SETTINGS input_format_null_as_default = 0;

SELECT x, variantType(x)
FROM file(concat(currentDatabase(), '_06374_native_lc_variant.native'), Native, 'x Variant(LowCardinality(String), Int64) DEFAULT toInt64(42)')
SETTINGS input_format_null_as_default = 1;
