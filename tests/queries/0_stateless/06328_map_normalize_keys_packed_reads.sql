SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;
CREATE TABLE packed_map (id UInt64, m Map(String, UInt64), other Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_full_part_storage = '1G', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         map_normalize_keys = 1, replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types', index_granularity = 2;
INSERT INTO packed_map SELECT number, map('a', number + 1), map('s', toString(number)) FROM numbers(16);
DETACH TABLE packed_map;
ATTACH TABLE packed_map;
SELECT part_type, part_storage_type FROM system.parts WHERE active AND database = currentDatabase() AND table = 'packed_map';
SELECT sum(m['a']), sum(toUInt64(other['s'])) FROM packed_map WHERE mapContains(m, 'a');
SELECT count() FROM packed_map WHERE m['absent'] > 0;
DROP TABLE packed_map;
