-- Guards in the partial merge join constructor, MergeJoin::MergeJoin (src/Interpreters/MergeJoin.cpp).
-- Expected behaviour from the setting descriptions in src/Core/Settings.cpp:
--   partial_merge_join_rows_in_right_blocks -- "Possible values: Any positive integer."
--   join_on_disk_max_files_to_merge -- "Possible values: Any positive integer, starting from 2."
--   partial_merge_join_left_table_buffer_bytes -- "If not 0 group left table blocks in bigger ones
--   for left-side table in partial merge join"; the source notes that the grouping itself is
--   disabled (https://github.com/ClickHouse/ClickHouse/issues/31009), so a non-zero value must
--   leave the result of the join unchanged.
-- The left keys are 0..3 and the right keys are 2..5, so exactly two keys match.

-- The strictness variants that the partial merge join supports: ANY, SEMI and ALL.
SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
ANY INNER JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge';

SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
SEMI LEFT JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge';

SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
ALL FULL JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge';

-- Zero rows per right block is outside the documented range: the join is rejected before it runs.
SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
ALL INNER JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge', partial_merge_join_rows_in_right_blocks = 0; -- { serverError PARAMETER_OUT_OF_BOUND }

-- Fewer than two files to merge is outside the documented range and is rejected the same way.
SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
ALL INNER JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge', join_on_disk_max_files_to_merge = 1; -- { serverError PARAMETER_OUT_OF_BOUND }

-- A non-zero left table buffer is accepted and keeps the same result.
SELECT count(), sum(l.v), sum(r.w)
FROM (SELECT number AS k, number * 10 AS v FROM numbers(4)) AS l
ALL INNER JOIN (SELECT number + 2 AS k, number * 100 AS w FROM numbers(4)) AS r ON l.k = r.k
SETTINGS join_algorithm = 'partial_merge', partial_merge_join_left_table_buffer_bytes = 1000000;
