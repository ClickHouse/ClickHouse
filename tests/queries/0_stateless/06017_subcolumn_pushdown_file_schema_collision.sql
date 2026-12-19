-- Tags: no-fasttest
-- Tag no-fasttest: Parquet

-- `optimize_push_subcolumns_into_subqueries` must not push a tuple element into a storage that reads files: the file
-- can have more fields than the declared structure, and its flattened name can collide with one of them.

SET enable_analyzer = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06017.parquet', 'Parquet', 'tup Tuple(a UInt64), `tup.a` UInt64')
SETTINGS engine_file_truncate_on_insert = 1 VALUES ((42), 99);

SELECT tup.a FROM (SELECT tup FROM file(currentDatabase() || '_06017.parquet', 'Parquet', 'tup Tuple(a UInt64)'))
SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT tup.a FROM (SELECT tup FROM file(currentDatabase() || '_06017.parquet', 'Parquet', 'tup Tuple(a UInt64)'))
SETTINGS optimize_push_subcolumns_into_subqueries = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06017_case.parquet', 'Parquet', 'tup Tuple(a UInt64), `TUP.A` UInt64')
SETTINGS engine_file_truncate_on_insert = 1 VALUES ((43), 99);

SELECT tup.a FROM (SELECT tup FROM file(currentDatabase() || '_06017_case.parquet', 'Parquet', 'tup Tuple(a UInt64)'))
SETTINGS optimize_push_subcolumns_into_subqueries = 1, input_format_parquet_case_insensitive_column_matching = 1;
