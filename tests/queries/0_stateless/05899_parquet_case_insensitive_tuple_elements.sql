-- With input_format_parquet_case_insensitive_column_matching, the elements of a requested Tuple are paired with the fields
-- of a Parquet struct as CAST pairs tuple elements: the field spelled the same, else the only one differing by case.
SET engine_file_truncate_on_insert = 1, input_format_parquet_case_insensitive_column_matching = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_one.parquet', Parquet) SELECT
    tuple(7)::Tuple(A Int32) AS s, [tuple(7)]::Array(Tuple(A Int32)) AS l,
    map('k', tuple(7))::Map(String, Tuple(A Int32)) AS m, tuple(tuple(7))::Tuple(x Tuple(A Int32)) AS d;
SELECT * FROM file(currentDatabase() || '_one.parquet', Parquet, 's Tuple(a Int32, A Int32), l Array(Tuple(a Int32, A Int32)), m Map(String, Tuple(a Int32, A Int32)), d Tuple(x Tuple(a Int32, A Int32))');
SELECT * FROM file(currentDatabase() || '_one.parquet', Parquet, 's Nullable(Tuple(a Int32, A Int32))');
SELECT * FROM file(currentDatabase() || '_one.parquet', Parquet, 's Tuple(A Int32, a Int32)');
SELECT * FROM file(currentDatabase() || '_one.parquet', Parquet, 's Tuple(a Int32)');
SELECT s FROM file(currentDatabase() || '_one.parquet', Parquet, 's Tuple(a Int32, A Int32)') WHERE s.A = 7;
SELECT CAST(tuple(7)::Tuple(A Int32) AS Tuple(a Int32, A Int32));

INSERT INTO FUNCTION file(currentDatabase() || '_two.parquet', Parquet) SELECT
    (1, 2)::Tuple(a Int32, A Int32) AS s, (11, 22)::Tuple(AB Int32, ab Int32) AS t;
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 's Tuple(a Int32)');
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 's Tuple(A Int32)');
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 's Tuple(A Int32, a Int32)');
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 't Tuple(ab Int32)');
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 't Tuple(Ab Int32)'); -- { serverError AMBIGUOUS_COLUMN_NAME }
SELECT * FROM file(currentDatabase() || '_two.parquet', Parquet, 's Tuple(a Int32, A Int32)') SETTINGS input_format_parquet_case_insensitive_column_matching = 0;
