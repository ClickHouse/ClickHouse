SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;
DROP TABLE IF EXISTS lc_keys;
CREATE TABLE lc_keys
(
    id UInt8,
    raw Map(LowCardinality(String), String),
    attrs ALIAS mapFilter((k, v) -> k != 'hidden', raw)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO lc_keys VALUES (1, map('hidden', 'private', 'a\0', 'zero')), (2, map('a', 'short'));

SELECT id, attrs['a'], has(attrs, 'a'), mapContainsKey(attrs, 'a\0') FROM lc_keys ORDER BY id;
SELECT id, attrs['a'], has(attrs, 'a'), mapContainsKey(attrs, 'a\0') FROM lc_keys ORDER BY id SETTINGS optimize_map_alias_pushdown = 0;

-- Both representations of the denied key should eliminate the read.
SELECT count() FROM lc_keys WHERE attrs[toLowCardinality('hidden')] = 'private' SETTINGS max_rows_to_read = 1;
SELECT count() FROM lc_keys WHERE attrs['hidden'] = 'private' SETTINGS max_rows_to_read = 1;
SELECT count() FROM lc_keys WHERE has(attrs, 'hidden') SETTINGS max_rows_to_read = 1;
SELECT count() FROM lc_keys WHERE mapContainsKey(attrs, 'hidden') SETTINGS max_rows_to_read = 1;
DROP TABLE lc_keys;
