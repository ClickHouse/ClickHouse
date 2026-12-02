-- Tags: no-fasttest, no-distributed-cache, no-parallel-replicas
-- Tag no-fasttest: needs S3. Tag no-distributed-cache: reads through the distributed cache count as cached.
-- (the two-stage codes rewrite is disabled under parallel replicas, so the plan-shape assertions cannot hold there.)
-- From object storage without a cache, the returned columns are read for the final LIMIT rows only if they average at
-- least 1000 bytes per row; with a cache, from 64 bytes, as on a local disk.

SET enable_quantized_codec = 1;
SET vector_search_use_quantized_codes = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 1000000;
SET vector_search_index_fetch_multiplier = 8;

DROP TABLE IF EXISTS tab_no_cache;
DROP TABLE IF EXISTS tab_cache;

CREATE TABLE tab_no_cache (id UInt32, vec Array(Float32) CODEC(Quantized('rabitq', 64)), text String, doc String)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', index_granularity = 128, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE tab_cache (id UInt32, vec Array(Float32) CODEC(Quantized('rabitq', 64)), text String, doc String)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_cache', index_granularity = 128, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- `text` is about 110 bytes per row, `doc` about 1010.
INSERT INTO tab_no_cache SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)),
    concat('row-', toString(number), '-', repeat('x', 100)), concat('doc-', toString(number), '-', repeat('y', 1000)) FROM numbers(0, 1500);
INSERT INTO tab_no_cache SELECT number, arrayMap(j -> toFloat32(sipHash64(number, j) % 2000 / 1000.0 - 1.0), range(64)),
    concat('row-', toString(number), '-', repeat('x', 100)), concat('doc-', toString(number), '-', repeat('y', 1000)) FROM numbers(1500, 1500);
INSERT INTO tab_cache SELECT * FROM tab_no_cache WHERE id < 1500;
INSERT INTO tab_cache SELECT * FROM tab_no_cache WHERE id >= 1500;

SELECT 'No cache, narrow columns';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1
    SELECT id, left(text, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 5)
WHERE explain ILIKE '%Lazily read columns%';

SELECT 'No cache, wide columns';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1
    SELECT id, left(doc, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 5)
WHERE explain ILIKE '%Lazily read columns%';

SELECT 'Cache, narrow columns';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1
    SELECT id, left(text, 8) FROM tab_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_cache WHERE id = 123)) LIMIT 5
    SETTINGS enable_filesystem_cache = 1)
WHERE explain ILIKE '%Lazily read columns%';

SELECT 'Cache disabled, narrow columns';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN actions = 1
    SELECT id, left(text, 8) FROM tab_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_cache WHERE id = 123)) LIMIT 5
    SETTINGS enable_filesystem_cache = 0)
WHERE explain ILIKE '%Lazily read columns%';

SELECT 'Rows';
SELECT id, left(text, 8), left(doc, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 3;
SELECT id, left(doc, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 3;
SELECT id, left(text, 8) FROM tab_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_cache WHERE id = 123)) LIMIT 3;

SELECT 'Rows, setting disabled';
SET vector_search_lazy_materialization_after_rescoring = 0;
SELECT id, left(text, 8), left(doc, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 3;
SELECT id, left(doc, 8) FROM tab_no_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_no_cache WHERE id = 123)) LIMIT 3;
SELECT id, left(text, 8) FROM tab_cache ORDER BY L2Distance(vec, (SELECT vec FROM tab_cache WHERE id = 123)) LIMIT 3;

DROP TABLE tab_no_cache;
DROP TABLE tab_cache;
