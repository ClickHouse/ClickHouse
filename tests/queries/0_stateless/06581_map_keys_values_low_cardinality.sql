-- `mapKeys` and `mapValues` do not expand the `LowCardinality` side of the map that they do not return.
-- The values, the result types and the matching of skip indexes stay the same.

SELECT mapKeys(m), toTypeName(mapKeys(m)), mapValues(m), toTypeName(mapValues(m))
FROM (SELECT materialize(CAST(map('a', NULL, 'b', 'x'), 'Map(LowCardinality(String), LowCardinality(Nullable(String)))')) AS m);

SELECT mapKeys(m), isConstant(mapKeys(m)), mapValues(m), isConstant(mapValues(m))
FROM (SELECT CAST(map('a', 'x'), 'Map(LowCardinality(String), LowCardinality(String))') AS m);

SELECT mapValues(m), toTypeName(mapValues(m))
FROM (SELECT materialize(CAST(map('a', map('b', ['c'])), 'Map(LowCardinality(String), Map(LowCardinality(String), Array(LowCardinality(String))))')) AS m);

-- A skip index matches if the query spells a constant of the index expression as `LowCardinality` or `Nullable`.
DROP TABLE IF EXISTS t_map_lc_index;
CREATE TABLE t_map_lc_index
(
    k String,
    d DateTime('UTC'),
    INDEX idx_keys mapKeys(extractKeyValuePairs(k, ':', ',')) TYPE set(0) GRANULARITY 1,
    INDEX idx_values mapValues(extractKeyValuePairs(k, ':', ',')) TYPE set(0) GRANULARITY 1,
    INDEX idx_format formatDateTime(d, '%H') TYPE set(0) GRANULARITY 1,
    INDEX idx_like mapContainsKeyLike(extractKeyValuePairs(k, ':', ','), 'k7') TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_map_lc_index SELECT 'k' || number || ':v' || number, number * 3600 FROM numbers(10);

SELECT 'mapKeys', count() FROM t_map_lc_index WHERE has(mapKeys(extractKeyValuePairs(k, toLowCardinality(':'), ',')), 'k7') SETTINGS force_data_skipping_indices = 'idx_keys';
SELECT 'mapKeys, Nullable', count() FROM t_map_lc_index WHERE has(mapKeys(extractKeyValuePairs(k, toNullable(':'), ',')), 'k7') SETTINGS force_data_skipping_indices = 'idx_keys';
SELECT 'mapValues', count() FROM t_map_lc_index WHERE has(mapValues(extractKeyValuePairs(k, toLowCardinality(':'), ',')), 'v7') SETTINGS force_data_skipping_indices = 'idx_values';
SELECT 'formatDateTime', count() FROM t_map_lc_index WHERE formatDateTime(d, toLowCardinality('%H')) = '07' SETTINGS force_data_skipping_indices = 'idx_format';
SELECT 'mapContainsKeyLike', count() FROM t_map_lc_index WHERE mapContainsKeyLike(extractKeyValuePairs(k, toLowCardinality(':'), ','), 'k7') SETTINGS force_data_skipping_indices = 'idx_like';

DROP TABLE t_map_lc_index;
