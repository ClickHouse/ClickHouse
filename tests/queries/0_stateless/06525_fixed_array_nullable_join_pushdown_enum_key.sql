-- The recursive inspectors of types look inside `FixedArray`.

-- `hasTypeThatCanContainNulls`: a filter that throws on `NULL` elements must not be pushed down to the other side of a join.
SELECT count()
FROM values('k FixedArray(1, Nullable(UInt64))', [6]) AS a
INNER JOIN values('k FixedArray(1, Nullable(UInt64))', [6], [NULL]) AS b
    ON a.k = b.k
WHERE CAST(a.k[1], 'UInt64') > 5
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 'false', query_plan_filter_push_down = 1;

-- `hasEnum`: the primary key uses the names of the `Enum` elements inside a `FixedArray` inside a `Tuple` constant.
DROP TABLE IF EXISTS fixed_array_enum_key;
CREATE TABLE fixed_array_enum_key (v Tuple(Array(String))) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO fixed_array_enum_key VALUES ((['3'])), ((['7']));
SELECT v FROM fixed_array_enum_key WHERE v = tuple(CAST(['7'], 'FixedArray(1, Enum8(\'7\' = 3))')) SETTINGS use_primary_key = 1, use_skip_indexes = 0;
SELECT v FROM fixed_array_enum_key WHERE v = tuple(CAST(['7'], 'FixedArray(1, Enum8(\'7\' = 3))')) SETTINGS use_primary_key = 0, use_skip_indexes = 0;
DROP TABLE fixed_array_enum_key;
