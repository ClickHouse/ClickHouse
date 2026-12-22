SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS inline_maps;
CREATE TABLE inline_maps (service String, raw Map(String, String)) ENGINE = MergeTree ORDER BY service;
INSERT INTO inline_maps VALUES ('api', map('service', 'old', 'extra', 'x')), ('db', map());

SET optimize_map_alias_pushdown = 0;
SELECT mapUpdate(raw, map('service', service))['service'], raw['service'],
       has(mapUpdate(raw, map('service', service)), 'extra'),
       mapContainsKey(map('service', service), 'service')
FROM inline_maps ORDER BY service;

SET optimize_map_alias_pushdown = 1;
SELECT mapUpdate(raw, map('service', service))['service'], raw['service'],
       has(mapUpdate(raw, map('service', service)), 'extra'),
       mapContainsKey(map('service', service), 'service')
FROM inline_maps ORDER BY service;

-- The lookup must expose the sorting key to the primary index.
SELECT count() FROM inline_maps WHERE mapUpdate(raw, map('service', service))['service'] = 'api'
SETTINGS force_primary_key = 1;

-- A table expression cannot capture an enclosing lambda's argument.
SELECT arrayMap(x -> map('key', x, 'other', service)['key'], ['a', 'b']) FROM inline_maps ORDER BY service;

-- Side effects in other map values must still execute.
SELECT map('s',service,'t',throwIf(service='api')::String)['s'] FROM inline_maps; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
DROP TABLE inline_maps;
