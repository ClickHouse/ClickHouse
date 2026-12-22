SET optimize_functions_to_subcolumns = 0;
SET use_query_condition_cache = 0;
-- Normal projections cannot physically store a `map_normalize_keys` `Map` column (including `SELECT id, m['a']` which stores `m`).
CREATE TABLE order_projection_bad (id UInt64, m Map(String, UInt64), PROJECTION by_id (SELECT id, m ORDER BY id))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_normalize_keys=1, replace_long_file_name_to_hash=1, serialization_info_version='with_types'; -- { serverError BAD_ARGUMENTS }

CREATE TABLE order_projection_star (id UInt64, m Map(String, UInt64), PROJECTION by_id (SELECT * ORDER BY id))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_normalize_keys=1, replace_long_file_name_to_hash=1, serialization_info_version='with_types'; -- { serverError BAD_ARGUMENTS }

CREATE TABLE order_projection_normal_lookup (id UInt64, m Map(String, UInt64), PROJECTION by_id (SELECT id, m['a'] ORDER BY id))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_normalize_keys=1, replace_long_file_name_to_hash=1, serialization_info_version='with_types'; -- { serverError BAD_ARGUMENTS }

-- Aggregate projections over invariant scalar key lookups (`m['a']`) store only scalars and match base parts.
CREATE TABLE order_projection (id UInt64, m Map(String, UInt64), PROJECTION by_id (SELECT id, sum(m['a']) GROUP BY id))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_normalize_keys=1, replace_long_file_name_to_hash=1, serialization_info_version='with_types',
         materialize_projections_on_insert=1, index_granularity=1;
INSERT INTO order_projection SELECT number, map('b', number, 'a', number+1, 'a', number+99) FROM numbers(20);
SELECT id, sum(m['a']) FROM order_projection WHERE id=17 GROUP BY id SETTINGS optimize_use_projections=0;
SELECT id, sum(m['a']) FROM order_projection WHERE id=17 GROUP BY id SETTINGS optimize_use_projections=1,
    preferred_optimize_projection_name='by_id', force_optimize_projection_name='by_id';
DROP TABLE order_projection;
