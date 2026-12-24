-- Tags: no-fasttest
-- no-fasttest: Avro is not built in the fast test

-- An empty Avro array, or one whose last element is null, read into a flattened `Nested` member is a value, not an omitted field.
SET input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_avro_nested_default.avro', Avro)
SELECT n, n.c AS x, id
FROM values('n Array(Tuple(a Int32, c Nullable(Int32))), id UInt32', ([(1, 5), (2, NULL)], 1), ([], 2), ([(3, NULL), (4, 6)], 3))
SETTINGS engine_file_truncate_on_insert = 1;

SELECT id, `n.a`, `n.c`, x
FROM file(currentDatabase() || '_avro_nested_default.avro', Avro, '`n.a` Array(Int32), `n.c` Array(Int32) DEFAULT [7], x Array(Int32) DEFAULT [7], id UInt32')
ORDER BY id;
