SET enable_nullable_tuple_type = 1, engine_file_truncate_on_insert = 1, input_format_parquet_use_native_reader_v3 = 1;

-- A missing struct and a present struct with a NULL field have the same leaf value.
INSERT INTO FUNCTION file(currentDatabase() || '_strict_struct.parquet', Parquet, 'p Nullable(Tuple(a Nullable(Int32)))')
SELECT CAST(NULL, 'Nullable(Tuple(a Nullable(Int32)))');

SELECT p FROM file(currentDatabase() || '_strict_struct.parquet', Parquet, 'p Tuple(a Nullable(Int32))')
SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT p FROM file(currentDatabase() || '_strict_struct.parquet', Parquet, 'p Tuple(a Nullable(Int32))')
SETTINGS input_format_null_as_default = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_strict_struct.parquet', Parquet, 'p Nullable(Tuple(a Nullable(Int32)))')
SELECT CAST(tuple(NULL), 'Nullable(Tuple(a Nullable(Int32)))');

SELECT p FROM file(currentDatabase() || '_strict_struct.parquet', Parquet, 'p Tuple(a Nullable(Int32))')
SETTINGS input_format_null_as_default = 0;

-- The inner struct is missing, but its parent is present.
INSERT INTO FUNCTION file(currentDatabase() || '_nested_struct.parquet', Parquet, 'p Tuple(x Nullable(Tuple(a Nullable(Int32))))')
SELECT tuple(CAST(NULL, 'Nullable(Tuple(a Nullable(Int32)))'));

SELECT p FROM file(currentDatabase() || '_nested_struct.parquet', Parquet, 'p Tuple(x Tuple(a Nullable(Int32)))')
SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
