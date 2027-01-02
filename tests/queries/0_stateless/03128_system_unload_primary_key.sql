-- Tags: no-parallel, no-random-detach
-- Tag no-random-detach: the first `SELECT` expects the primary index of the inserted parts of `test` and `test2` in
--   memory (`primary_key_bytes_in_memory`), but `ATTACH` loads the parts without it (`primary_key_lazy_load`): `0`
DROP TABLE IF EXISTS test;
DROP TABLE IF EXISTS test2;

CREATE TABLE test (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1, use_primary_key_cache = 0;
CREATE TABLE test2 (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1, use_primary_key_cache = 0;

INSERT INTO test SELECT randomString(1000) FROM numbers(10000);
INSERT INTO test2 SELECT randomString(1000) FROM numbers(10000);

SELECT round(primary_key_bytes_in_memory, -7), round(primary_key_bytes_in_memory_allocated, -7) FROM system.parts WHERE database = currentDatabase() AND table IN ('test', 'test2');

SYSTEM UNLOAD PRIMARY KEY;

SELECT primary_key_bytes_in_memory, primary_key_bytes_in_memory_allocated FROM system.parts WHERE database = currentDatabase() AND table IN ('test', 'test2')