SET schema_inference_make_columns_nullable = 1;
SET input_format_try_infer_dates = 1;
SET input_format_csv_detect_header = 0;
SET input_format_csv_empty_as_default = 0;

SELECT toTypeName(c2), concat('[', c2, ']'), toTypeName(c3), concat('[', c3, ']')
FROM format(CSV, '1,2020-01-01,1.5\n2,,\n') ORDER BY c1;

SELECT toTypeName(d), concat('[', d, ']')
FROM format(CSVWithNames, 'id,d\n1,\n2,2020-01-01\n') ORDER BY id;

-- An unquoted empty field can explicitly represent `NULL`.
SELECT toTypeName(c2), isNull(c2)
FROM format(CSV, '1,2020-01-01\n2,\n') ORDER BY c1
SETTINGS format_csv_null_representation = '', schema_inference_make_columns_nullable = 'auto';

-- Quoted empty strings remain strings even when unquoted fields use defaults.
SELECT toTypeName(c2), concat('[', c2, ']')
FROM format(CSV, '1,2020-01-01\n2,""\n') ORDER BY c1
SETTINGS input_format_csv_empty_as_default = 1;

-- `TSKV` and `CustomSeparated` read empty values literally even when defaults are enabled for `TSV` and `CSV`.
SET input_format_tsv_empty_as_default = 1;
SET input_format_csv_empty_as_default = 1;

SELECT toTypeName(d), concat('[', d, ']')
FROM format(TSKV, 'id=1\td=2020-01-01\nid=2\td=\n') ORDER BY id;

SET input_format_custom_detect_header = 0;
SET format_custom_field_delimiter = '\t';
SET format_custom_row_after_delimiter = '\n';

SELECT toTypeName(c2), concat('[', c2, ']')
FROM format(CustomSeparated, '1\t2020-01-01\n2\t\n') ORDER BY c1
SETTINGS format_custom_escaping_rule = 'Escaped';

SELECT toTypeName(c2), concat('[', c2, ']')
FROM format(CustomSeparated, '1\t2020-01-01\n2\t\n') ORDER BY c1
SETTINGS format_custom_escaping_rule = 'Raw';

SELECT toTypeName(c2), concat('[', c2, ']')
FROM format(CustomSeparated, '1,2020-01-01\n2,\n') ORDER BY c1
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';
