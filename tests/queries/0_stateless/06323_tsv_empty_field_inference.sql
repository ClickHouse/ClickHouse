SET schema_inference_make_columns_nullable = 1;
SET input_format_try_infer_dates = 1;
SET input_format_tsv_empty_as_default = 0;

SELECT toTypeName(c1), ifNull(concat('[', toString(c1), ']'), 'NULL')
FROM format(TSV, '2020-01-01\n\n');

SELECT toTypeName(c1), ifNull(concat('[', toString(c1), ']'), 'NULL')
FROM format(TSVRaw, '2020-01-01\n\n');

SELECT toTypeName(x), ifNull(concat('[', toString(x), ']'), 'NULL')
FROM format(TSKV, 'x=2020-01-01\nx=\n');

SELECT toTypeName(c1), ifNull(toString(c1), 'NULL')
FROM format(TSV, '2020-01-01\n\\N\n');

SELECT toTypeName(c1), ifNull(toString(c1), 'NULL')
FROM format(TSV, '2020-01-01\n\n')
SETTINGS format_tsv_null_representation = '';

SELECT toTypeName(c1), ifNull(toString(c1), 'NULL')
FROM format(TSV, '2020-01-01\n\n')
SETTINGS input_format_tsv_empty_as_default = 1;

SELECT c1, c2 FROM format(TSV, '\tfoo\n42\tbar\n') SETTINGS input_format_tsv_detect_header = 1;

SELECT c1, c2 FROM format(TSVRaw, '\tfoo\n42\tbar\n') SETTINGS input_format_tsv_detect_header = 1;

SELECT sum(c1) FROM format(TSV, '1\n\n\n')
SETTINGS input_format_tsv_skip_trailing_empty_lines = 1;

SELECT sum(c1) FROM format(TSVRaw, '1\n\n\n')
SETTINGS input_format_tsv_skip_trailing_empty_lines = 1;
