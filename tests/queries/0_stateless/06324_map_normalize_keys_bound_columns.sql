SET use_query_condition_cache = 0;

CREATE TABLE bound_columns (id UInt8, m Map(String, UInt8), `m.key_x` UInt8, `m.exists_y` UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types', map_normalize_keys = 1,
         min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO bound_columns VALUES (1, {'z': 1}, 7, 0), (2, {}, 0, 1);

-- These are ordinary physical columns, not the value/presence of a key of `m`.
SET use_skip_indexes = 0;
SELECT id FROM bound_columns WHERE `m.key_x` = 7 ORDER BY id;
SELECT id FROM bound_columns PREWHERE `m.exists_y` ORDER BY id;
SET use_skip_indexes = 1;
SELECT id FROM bound_columns WHERE `m.key_x` = 7 ORDER BY id;
SELECT id FROM bound_columns PREWHERE `m.exists_y` ORDER BY id;
SELECT id FROM bound_columns WHERE `m.key_x` = 7 OR mapContains(m, 'absent') ORDER BY id;

DROP TABLE bound_columns;
