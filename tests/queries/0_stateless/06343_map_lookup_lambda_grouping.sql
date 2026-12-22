SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;

DROP TABLE IF EXISTS grouped_map_lookups;
CREATE TABLE grouped_map_lookups
(
    service String,
    raw Map(String, String),
    attrs ALIAS mapUpdate(raw, map('service', service))
) ENGINE = Memory;
INSERT INTO grouped_map_lookups VALUES ('api', map()), ('api', map('service', 'old'));

-- The lambda captures the same lookup as the grouping key.
SELECT arrayMap(suffix -> concat(attrs['service'], suffix), ['1', '2']), count()
FROM grouped_map_lookups GROUP BY attrs['service'];

-- A lookup depending on a lambda argument must stay inside the lambda.
SELECT arrayMap(s -> map('service', s, 'other', service)['service'], ['x', 'y'])
FROM grouped_map_lookups LIMIT 1;

DROP TABLE grouped_map_lookups;
