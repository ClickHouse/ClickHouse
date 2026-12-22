-- Tags: no-fasttest
-- no-fasttest: the ORC format is not available in fasttest builds

-- ORC string column written with a dictionary, read as LowCardinality.
INSERT INTO FUNCTION file(currentDatabase() || '_06210.orc', ORC) SELECT number AS id, ['a', 'b'][number % 2 + 1] AS s FROM numbers(4) SETTINGS output_format_orc_dictionary_key_size_threshold = 1, engine_file_truncate_on_insert = 1;
SELECT toTypeName(s) FROM file(currentDatabase() || '_06210.orc', ORC) LIMIT 1;
SELECT id, s, variantType(s) FROM file(currentDatabase() || '_06210.orc', ORC, 'id UInt64, s Variant(String, Int64)') ORDER BY id;

-- Arrow dictionary column.
INSERT INTO FUNCTION file(currentDatabase() || '_06210.arrow', Arrow) SELECT toLowCardinality(toString(number % 2)) AS s FROM numbers(2) SETTINGS output_format_arrow_low_cardinality_as_dictionary = 1, engine_file_truncate_on_insert = 1;
SELECT toTypeName(s) FROM file(currentDatabase() || '_06210.arrow', Arrow) LIMIT 1;
SELECT s, variantType(s) FROM file(currentDatabase() || '_06210.arrow', Arrow, 's Variant(Int64, String)') ORDER BY toString(s);

-- Native LowCardinality columns.
INSERT INTO FUNCTION file(currentDatabase() || '_06210_lc.native', Native) SELECT toLowCardinality('a') AS s SETTINGS engine_file_truncate_on_insert = 1;
SELECT s, variantType(s) FROM file(currentDatabase() || '_06210_lc.native', Native, 's Variant(Int64, String)');

INSERT INTO FUNCTION file(currentDatabase() || '_06210_lcn.native', Native) SELECT toLowCardinality(toNullable('a')) AS s SETTINGS engine_file_truncate_on_insert = 1;
SELECT s, variantType(s) FROM file(currentDatabase() || '_06210_lcn.native', Native, 's Variant(Int64, String)');

INSERT INTO FUNCTION file(currentDatabase() || '_06210_lcn_null.native', Native) SELECT toLowCardinality(if(number = 1, NULL, 'a')) AS s FROM numbers(3) SETTINGS engine_file_truncate_on_insert = 1;
SELECT s, variantType(s) FROM file(currentDatabase() || '_06210_lcn_null.native', Native, 's Variant(Int64, String)') SETTINGS input_format_null_as_default = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_06210_lc_array.native', Native) SELECT [toLowCardinality('a')] AS s SETTINGS engine_file_truncate_on_insert = 1;
SELECT s FROM file(currentDatabase() || '_06210_lc_array.native', Native, 's Array(Variant(Int64, String))');

-- An exact LowCardinality member is kept.
SELECT s, variantType(s) FROM file(currentDatabase() || '_06210_lc.native', Native, 's Variant(Int64, LowCardinality(String))');
