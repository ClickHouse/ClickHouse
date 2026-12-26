-- Random settings limits: enable_writes_to_columns_cache=(0, 0)
-- `apply_string_filters_during_scan` is not applied by a query that applies patch parts, also to a part that has no patches.

-- The string filters are not applied when the read columns may be written to the columns cache,
-- and the test checks whether they are applied.
SET use_columns_cache = 0;
SET apply_string_filters_during_scan = 1;

DROP TABLE IF EXISTS t_string_filter_patch_parts;
CREATE TABLE t_string_filter_patch_parts (k String, v Int64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', ratio_of_defaults_for_sparse_serialization = 1.0;
SYSTEM STOP MERGES t_string_filter_patch_parts;
INSERT INTO t_string_filter_patch_parts SELECT leftPad(toString(number), 6, '0'), number FROM numbers(1000);
INSERT INTO t_string_filter_patch_parts SELECT leftPad(toString(number), 6, '0'), number FROM numbers(1000, 1000);

-- `enable_parallel_replicas = 0`: with parallel replicas another replica may do the read,
-- and its `ProfileEvents` never reach this query's `query_log` row.
SELECT k, v FROM t_string_filter_patch_parts PREWHERE k = '000123' SETTINGS enable_parallel_replicas = 0, log_comment = '05980_case_no_patch_parts';

-- A patch part for the second data part only.
UPDATE t_string_filter_patch_parts SET v = -1 WHERE k = '001500';

SELECT k, v FROM t_string_filter_patch_parts PREWHERE k = '001500' SETTINGS enable_parallel_replicas = 0, log_comment = '05980_case_part_with_patches';
SELECT k, v FROM t_string_filter_patch_parts PREWHERE k = '000123' SETTINGS enable_parallel_replicas = 0, log_comment = '05980_case_part_without_patches';
SELECT k, v FROM t_string_filter_patch_parts PREWHERE k = '000123' SETTINGS enable_parallel_replicas = 0, apply_patch_parts = 0, log_comment = '05980_case_patches_not_applied';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, sum(ProfileEvents['StringValueFilterValuesChecked']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment LIKE '05980\_case\_%' AND type = 'QueryFinish'
GROUP BY log_comment ORDER BY log_comment;

DROP TABLE t_string_filter_patch_parts;
