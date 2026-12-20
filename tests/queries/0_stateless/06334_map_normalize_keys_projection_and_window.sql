SET async_insert = 0, optimize_functions_to_subcolumns = 1, check_query_single_value_result = 1;
CREATE TABLE window_map (id UInt64, m Map(String, LowCardinality(String)), dm Map(Dynamic, UInt8) MATERIALIZED map(CAST(id, 'Dynamic'), 1))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    materialize_projections_on_insert = 1;
ALTER TABLE window_map ADD PROJECTION by_id_bad (SELECT id, m ORDER BY id) WITH SETTINGS (map_normalize_keys = 1); -- { serverError BAD_ARGUMENTS }
ALTER TABLE window_map ADD PROJECTION by_id (SELECT id, m['k'], count() GROUP BY id, m['k']);
-- Comparable derived `Map(UInt64, UInt8)` is normalizable and rejected in projections;
-- non-comparable `Map(Dynamic, UInt8)` stays ineligible and is allowed.
ALTER TABLE window_map ADD PROJECTION by_map_bad (SELECT map(id, 1), count() GROUP BY map(id, 1)); -- { serverError BAD_ARGUMENTS }
ALTER TABLE window_map ADD PROJECTION by_map (SELECT id, dm ORDER BY id);
INSERT INTO window_map VALUES (1, {'k':'b','x':'0','k':'a'}), (2, {'k':'b'});
INSERT INTO window_map VALUES (3, {'k':'a'}), (4, {});
OPTIMIZE TABLE window_map FINAL;
DETACH TABLE window_map;
ATTACH TABLE window_map;
CHECK TABLE window_map;
SELECT countIf(explain LIKE '%m.key_k%') > 0 FROM (EXPLAIN actions = 1 SELECT m[toLowCardinality(toNullable('k'))] FROM window_map);
SELECT id, toTypeName(m[toLowCardinality(toNullable('k'))]), row_number() OVER (PARTITION BY m['k'] ORDER BY id) FROM window_map ORDER BY id;
SELECT id, m['k'], count() FROM window_map WHERE id = 1 GROUP BY id, m['k'] ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, optimize_use_projections = 1,
    preferred_optimize_projection_name = 'by_id', force_optimize_projection_name = 'by_id';
SELECT count(), any(type)
FROM system.projection_parts_columns
WHERE active AND database = currentDatabase() AND table = 'window_map' AND name = 'by_map' AND column = 'dm';
SELECT id, dm FROM window_map ORDER BY id;
DROP TABLE window_map;
