SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS encoded_keys;
CREATE TABLE encoded_keys
(
    service String,
    raw Map(LowCardinality(String), String),
    attrs Map(LowCardinality(String), String) ALIAS mapUpdate(raw, map('service', service))
) ENGINE = MergeTree ORDER BY service;
INSERT INTO encoded_keys VALUES ('api', map('service', 'old', 'a\0', 'zero')), ('db', map('a', 'value'));

SET optimize_map_alias_pushdown = 0;
SELECT attrs['service'], attrs['a'], attrs['a\0'], has(attrs, 'a'), mapContainsKey(attrs, 'a\0') FROM encoded_keys ORDER BY service;

SET optimize_map_alias_pushdown = 1;
SELECT attrs['service'], attrs['a'], attrs['a\0'], has(attrs, 'a'), mapContainsKey(attrs, 'a\0') FROM encoded_keys ORDER BY service;
SELECT count() FROM encoded_keys WHERE attrs['service'] = 'api' SETTINGS force_primary_key = 1;
SELECT count() FROM encoded_keys WHERE mapUpdate(raw, map('service', service))['service'] = 'api' SETTINGS force_primary_key = 1;
DROP TABLE encoded_keys;
