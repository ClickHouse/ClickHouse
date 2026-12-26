SET schema_inference_make_columns_nullable = 1;
SET input_format_tsv_detect_header = 1;

SELECT toTypeName(c1), c1, isNull(c1)
FROM format(TSV, 'NULL\n42\n\\N\n');

SELECT toTypeName(c1), c1
FROM format(TSVRaw, '2020-01-01\nNuLl\n')
SETTINGS schema_inference_make_columns_nullable = 0;

SELECT id FROM format(TSV, 'id\n42\n');

SELECT toTypeName(c1), isNull(c1)
FROM format(TSV, 'NULL\n42\n')
SETTINGS format_tsv_null_representation = 'NULL';

SELECT toTypeName(c1), c1 FROM format(TSV, '[NULL,42]\n');
