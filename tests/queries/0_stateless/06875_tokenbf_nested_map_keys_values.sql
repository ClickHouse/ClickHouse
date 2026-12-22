-- https://github.com/ClickHouse/ClickHouse/issues/144686
-- With `mapKeys(m)` in the same index, `mapKeys(m['a'])` and `mapValues(m['a'])` are probed with the needle, not with the map key 'a'.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 0;
SET use_query_condition_cache = 0;
-- Keep `m['a']` as the indexed expression even when bucketed maps expose it as a subcolumn.
SET optimize_functions_to_subcolumns = 0;

DROP TABLE IF EXISTS t_nested_keys;
DROP TABLE IF EXISTS t_nested_values;

CREATE TABLE t_nested_keys (id UInt64, m Map(String, Map(String, String)), INDEX idx (mapKeys(m), mapKeys(m['a'])) TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
CREATE TABLE t_nested_values (id UInt64, m Map(String, Map(String, String)), INDEX idx (mapKeys(m), mapValues(m['a'])) TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';

INSERT INTO t_nested_keys VALUES (1, map('a', map('x', 'v'))), (2, map('a', map('a', 'a'))), (3, map('b', map('x', 'v')));
INSERT INTO t_nested_values SELECT * FROM t_nested_keys;

SELECT groupArray(id) FROM (SELECT id FROM t_nested_keys WHERE mapContainsKey(m['a'], 'x') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_nested_keys WHERE mapContainsKeyLike(m['a'], 'x%') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_nested_values WHERE mapContainsValue(m['a'], 'v') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM t_nested_values WHERE mapContainsValueLike(m['a'], 'v%') ORDER BY id);

DROP TABLE t_nested_keys;
DROP TABLE t_nested_values;
