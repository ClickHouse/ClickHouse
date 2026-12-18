-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- `Dynamic(max_types=0)` keeps every value in its shared variant, also when the column is formed by the
-- columnar fast path for a homogeneous shredded scalar `typed_value`.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET allow_experimental_dynamic_type = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_reader_5_homogeneous.parquet', Parquet)
SELECT number::Int64::Dynamic AS d FROM numbers(3);

SELECT d, dynamicType(d), isDynamicElementInSharedData(d)
FROM file(currentDatabase() || '_reader_5_homogeneous.parquet', Parquet, 'd Dynamic(max_types = 0)')
ORDER BY toString(d);

SELECT d, dynamicType(d), isDynamicElementInSharedData(d)
FROM file(currentDatabase() || '_reader_5_homogeneous.parquet', Parquet, 'd Dynamic')
ORDER BY toString(d);

-- Control: mixed types take the per-row path.
INSERT INTO FUNCTION file(currentDatabase() || '_reader_5_mixed.parquet', Parquet)
SELECT * FROM values('d Dynamic', 0::Int64, 'x');

SELECT d, dynamicType(d), isDynamicElementInSharedData(d)
FROM file(currentDatabase() || '_reader_5_mixed.parquet', Parquet, 'd Dynamic(max_types = 0)')
ORDER BY toString(d);
