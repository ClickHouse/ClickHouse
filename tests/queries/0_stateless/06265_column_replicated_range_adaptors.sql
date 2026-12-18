-- The element limit counts every logical row, including repeated defaults of a sparse column.
SET max_threads = 1, max_block_size = 8192;

DROP TABLE IF EXISTS sparse_range;
CREATE TABLE sparse_range (start UInt64) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse_range SELECT number = 0 FROM numbers(100);

SELECT sum(length(range(start, 100))) FROM sparse_range
SETTINGS function_range_max_elements_in_block = 1000; -- { serverError ARGUMENT_OUT_OF_BOUND }

DROP TABLE sparse_range;

-- Each stored value produces three elements. Two copies exceed the limit of four,
-- including when the function runs inside a lambda or through a type adaptor.
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0, function_range_max_elements_in_block = 4;

DROP TABLE IF EXISTS range_starts;
CREATE TABLE range_starts (n Nullable(UInt64), d Dynamic, v Variant(UInt32, DateTime)) ENGINE = Memory;
INSERT INTO range_starts SELECT 3, toUInt32(0), toUInt32(0);

SELECT range(n) FROM range_starts ARRAY JOIN [1, 2] AS i; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT arrayMap(x -> range(x), [n]) FROM range_starts ARRAY JOIN [1, 2] AS i; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT arrayMap(x -> range(least(x, n)), [n]) FROM range_starts ARRAY JOIN [1, 2] AS i; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT timeSeriesRange(d, toUInt32(2), 1) FROM range_starts ARRAY JOIN [1, 2] AS i; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT timeSeriesRange(v, toUInt32(2), 1) FROM range_starts ARRAY JOIN [1, 2] AS i; -- { serverError ARGUMENT_OUT_OF_BOUND }

DROP TABLE range_starts;
