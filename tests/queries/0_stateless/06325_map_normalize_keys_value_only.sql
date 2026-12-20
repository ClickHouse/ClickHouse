SET use_query_condition_cache = 0;
SET optimize_functions_to_subcolumns = 0;

CREATE TABLE value_only (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types', map_normalize_keys = 1,
         index_granularity = 2, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO value_only SELECT number, map('present', toInt64(number)) FROM numbers(8);

-- `isConstant` observes the representation, not the absent key's scalar value.
SELECT id FROM value_only WHERE NOT isConstant(m['absent']) ORDER BY id SETTINGS use_skip_indexes = 0;
SELECT id FROM value_only WHERE NOT isConstant(m['absent']) ORDER BY id SETTINGS use_skip_indexes = 1;

DROP TABLE value_only;
