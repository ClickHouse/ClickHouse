SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;

DROP TABLE IF EXISTS alias_routes;
CREATE TABLE alias_routes
(
    id UInt8,
    service String,
    raw Map(String, String),
    routed ALIAS mapUpdate(raw, map('service', service)),
    attrs ALIAS mapFilter((k, v) -> k != 'hidden', routed),
    filtered ALIAS mapFilter((k, v) -> v != 'drop', raw),
    masked ALIAS mapApply((k, v) -> (k, if(k = 'k', '***', v)), attrs),
    chosen ALIAS if(id = 1, attrs, raw)
) ENGINE = MergeTree ORDER BY (service, id);

INSERT INTO alias_routes VALUES
    (1, 'api', map('service', 'old', 'k', 'drop', 'k', 'keep', 'hidden', 'secret')),
    (2, 'db', map('k', 'keep')),
    (3, 'web', map());

-- A value predicate can remove just the first occurrence of a key.
SELECT id, filtered['k'], has(filtered, 'k'), mapContainsKey(filtered, 'k') FROM alias_routes ORDER BY id;
SELECT id, filtered['k'], has(filtered, 'k'), mapContainsKey(filtered, 'k') FROM alias_routes ORDER BY id SETTINGS optimize_map_alias_pushdown = 0;

SELECT id, attrs['service'], has(attrs, 'hidden'), masked['k'], chosen['service'] = 'api' FROM alias_routes ORDER BY id;
SELECT id, attrs['service'], has(attrs, 'hidden'), masked['k'], chosen['service'] = 'api' FROM alias_routes ORDER BY id SETTINGS optimize_map_alias_pushdown = 0;

SELECT count() FROM alias_routes WHERE attrs['service'] = 'api' SETTINGS force_primary_key = 1;
SELECT count() FROM alias_routes WHERE attrs['hidden'] = 'secret' SETTINGS max_rows_to_read = 1;

DROP TABLE alias_routes;
