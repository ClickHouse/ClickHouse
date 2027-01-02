-- Tags: no-fasttest
-- no-fasttest: Parquet support is not built in fast-test images

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06402.parquet', Parquet)
SELECT tuple(number, number * 10)::Tuple(a Int32, b Int32) AS s, [tuple(number, number * 10)]::Array(Tuple(a Int32, b Int32)) AS arr,
    map('k', tuple(number, number * 10))::Map(String, Tuple(a Int32, b Int32)) AS m
FROM numbers(4);

-- An element that a requested tuple omits is still inside that tuple, so it can't be requested by its flattened path.
SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, 's Tuple(a Int32), `s.b` Int32'); -- { serverError COLUMN_QUERIED_MORE_THAN_ONCE }
SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, 's Tuple(a Int32), `s.b` Int32') PREWHERE s >= tuple(2); -- { serverError COLUMN_QUERIED_MORE_THAN_ONCE }
SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, 'arr Array(Tuple(a Int32)), `arr.b` Array(Int32)'); -- { serverError COLUMN_QUERIED_MORE_THAN_ONCE }
SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, 'm Map(String, Tuple(a Int32)), `m.value.b` Array(Int32)'); -- { serverError COLUMN_QUERIED_MORE_THAN_ONCE }

SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, 's Tuple(a Int32), `arr.b` Array(Int32)') ORDER BY ALL;
SELECT * FROM file(currentDatabase() || '_06402.parquet', Parquet, '`s.b` Int32, `arr.b` Array(Int32)') ORDER BY ALL;
