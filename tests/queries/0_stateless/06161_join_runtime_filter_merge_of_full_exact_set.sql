-- The runtime filter of a JOIN key that has no Bloom filter, such as a `Nullable(String)`, is an exact set of the keys:
-- every stream of the right side fills a set of its own, and the sets are merged. A set stops taking the keys of a block
-- once the bytes it has left cannot hold them. It is full then, and a full set is dropped. A set that takes the keys of
-- a full one must be dropped as well, although these keys can be few and short: here the set of `build_long` is full
-- after the first short keys of its only block, which ends with a key of 1 MB, and the set of `build_short` takes them.
-- Otherwise the filter passes only the keys that the full set happened to take, and the JOIN loses rows.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The limits of the exact set: 512 KiB hold about a half of the keys of the block by their average size.
SET join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 524288;

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS build_short;
DROP TABLE IF EXISTS build_long;

CREATE TABLE probe (k Nullable(String), lc LowCardinality(Nullable(String))) ENGINE = Memory;
CREATE TABLE build_short (k Nullable(String), lc LowCardinality(Nullable(String))) ENGINE = Memory;
CREATE TABLE build_long (k Nullable(String), lc LowCardinality(Nullable(String))) ENGINE = Memory;

-- A `Memory` table returns the blocks as they were inserted, so every table has one block.
SET max_block_size = 65409, max_insert_threads = 1, max_threads = 1;

INSERT INTO build_short VALUES ('short', 'short');
-- The long key is not a constant branch of `if`: the function would reserve its size for every row of the block.
INSERT INTO build_long
    SELECT 'key' || toString(number) || repeat('0123456789', if(number = 1999, 100000, 0)) AS k, k
    FROM numbers(2000);
INSERT INTO probe SELECT 'key' || toString(number) AS k, k FROM numbers(1999);

-- Two streams on the right side, so that the set of one is merged into the set of the other.
SET max_threads = 2;

SELECT 'Nullable(String), the short stream first', count()
FROM probe AS p INNER JOIN (SELECT k FROM build_short UNION ALL SELECT k FROM build_long) AS b ON p.k = b.k;

SELECT 'Nullable(String), the long stream first', count()
FROM probe AS p INNER JOIN (SELECT k FROM build_long UNION ALL SELECT k FROM build_short) AS b ON p.k = b.k;

SELECT 'LowCardinality(Nullable(String)), the short stream first', count()
FROM probe AS p INNER JOIN (SELECT lc FROM build_short UNION ALL SELECT lc FROM build_long) AS b ON p.lc = b.lc;

SELECT 'LowCardinality(Nullable(String)), the long stream first', count()
FROM probe AS p INNER JOIN (SELECT lc FROM build_long UNION ALL SELECT lc FROM build_short) AS b ON p.lc = b.lc;

-- With two keys, each of them has such a set, in addition to the filter on the tuple of the keys.
SELECT 'two keys, the short stream first', count()
FROM probe AS p INNER JOIN (SELECT k, lc FROM build_short UNION ALL SELECT k, lc FROM build_long) AS b ON p.k = b.k AND p.lc = b.lc;

SELECT 'two keys, the long stream first', count()
FROM probe AS p INNER JOIN (SELECT k, lc FROM build_long UNION ALL SELECT k, lc FROM build_short) AS b ON p.k = b.k AND p.lc = b.lc;

DROP TABLE probe;
DROP TABLE build_short;
DROP TABLE build_long;
