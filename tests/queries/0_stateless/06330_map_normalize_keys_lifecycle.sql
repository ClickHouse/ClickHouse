SET mutations_sync=2;
SET use_query_condition_cache=0;
SET check_query_single_value_result=1;
-- Non-invariant `TTL ... GROUP BY ... SET` referencing a `map_normalize_keys` `Map` is rejected.
CREATE TABLE rollup (id UInt32, ver DateTime, m Map(String,Int64), n UInt64)
ENGINE=MergeTree ORDER BY (id, ver) TTL ver + INTERVAL 1 DAY GROUP BY id SET m=argMax(m,ver), ver=max(ver), n=sum(n)
SETTINGS replace_long_file_name_to_hash=1, serialization_info_version='with_types', map_normalize_keys=1, min_bytes_for_wide_part=0; -- { serverError BAD_ARGUMENTS }

CREATE TABLE updated_basic (id UInt64, m Map(String,Int64), first String MATERIALIZED mapKeys(m)[1], first_alias String ALIAS mapKeys(m)[1], INDEX tags mapKeys(m) TYPE set(20) GRANULARITY 1)
ENGINE=MergeTree ORDER BY id SETTINGS map_serialization_version='basic', map_serialization_version_for_zero_level_parts='basic';
-- `MATERIALIZED` and `ALIAS` both observe the canonical normalized `Map` (keys sorted and deduplicated before
-- evaluating default/materialized expressions during INSERT, matching mutation/MATERIALIZE COLUMN behavior).
CREATE TABLE updated (id UInt64, m Map(String,Int64), val_mat Int64 MATERIALIZED m['z'], first String MATERIALIZED mapKeys(m)[1], first_alias String ALIAS mapKeys(m)[1])
ENGINE=MergeTree ORDER BY id SETTINGS replace_long_file_name_to_hash=1, serialization_info_version='with_types', map_normalize_keys=1, enable_block_number_column=1, enable_block_offset_column=1;
INSERT INTO updated (id,m) VALUES (1,{'z':10,'a':2,'z':99}), (2,{'y':3,'x':4}), (3,{'b':5,'':6});
INSERT INTO updated_basic (id,m) SELECT id, m FROM updated;
ALTER TABLE updated_basic MATERIALIZE INDEX tags;
SELECT id,m,toJSONString(first_alias) FROM updated_basic WHERE has(mapKeys(m),'a') ORDER BY id
SETTINGS use_skip_indexes=1, optimize_functions_to_subcolumns=0, force_data_skipping_indices='tags';
DROP TABLE updated_basic;
SELECT id, val_mat, m['z'], toJSONString(first), toJSONString(first_alias) FROM updated ORDER BY id;
UPDATE updated SET m=map('u',toInt64(7),'a',toInt64(8),'u',toInt64(9)) WHERE id=1 SETTINGS enable_lightweight_update=1;
SELECT id,m,toJSONString(first_alias) FROM updated WHERE mapContains(m,'u') ORDER BY id SETTINGS use_skip_indexes=1;
SELECT id,m,toJSONString(first_alias) FROM updated WHERE mapContains(m,'u') ORDER BY id SETTINGS use_skip_indexes=0;
DELETE FROM updated WHERE id=2;
OPTIMIZE TABLE updated FINAL;
SELECT id,m,toJSONString(first_alias) FROM updated ORDER BY id;
CHECK TABLE updated;
DROP TABLE updated;
