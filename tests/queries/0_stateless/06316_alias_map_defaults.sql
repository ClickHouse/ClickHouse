SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;

DROP TABLE IF EXISTS alias_defaults;
CREATE TABLE alias_defaults
(
    id UInt8,
    raw Map(String, String),
    nulls ALIAS map('k', NULL),
    attrs ALIAS mapUpdate(raw, map('k', 'yes'))
) ENGINE = Memory;
INSERT INTO alias_defaults VALUES (1, map('x', 'z'));

-- A null value does not imply an absent key.
SELECT has(nulls, 'k'), mapContainsKey(nulls, 'k'), has(nulls, 'missing') FROM alias_defaults;

-- The lookup is constant only for rows originating in the table.
SELECT l.number, attrs['k'], has(attrs, 'k')
FROM numbers(3) AS l LEFT JOIN alias_defaults AS r ON l.number = r.id
ORDER BY l.number SETTINGS join_use_nulls = 0;

SELECT attrs['k'], count() FROM alias_defaults
GROUP BY attrs['k'] WITH ROLLUP ORDER BY attrs['k'] SETTINGS group_by_use_nulls = 0;

DROP TABLE alias_defaults;
