SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS inline_keys;
CREATE TABLE inline_keys (k Tuple(Nullable(Int8)), v String) ENGINE = Memory;
INSERT INTO inline_keys VALUES (tuple(NULL), 'present');

-- Membership finds the stored tuple even though SQL equality can return NULL.
SELECT has(map(k, v), tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(map(k, v), tuple(CAST(NULL, 'Nullable(Int8)')))
FROM inline_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT has(map(k, v), tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(map(k, v), tuple(CAST(NULL, 'Nullable(Int8)')))
FROM inline_keys SETTINGS optimize_map_alias_pushdown = 1;

DROP TABLE inline_keys;
