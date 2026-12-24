-- JOIN runtime filters for `full_sorting_merge` with a MergeTree left side and a right side known to have at most
-- `join_runtime_filter_max_right_rows_for_full_sorting_merge` rows: the filter prunes the granules of the left side
-- that are not read yet when it completes.

SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_filter_max_right_rows_for_full_sorting_merge = 10000;
SET join_runtime_bloom_filter_bytes = 524288;
SET optimize_read_in_order = 1;
SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS c;
DROP TABLE IF EXISTS cn;
DROP TABLE IF EXISTS cs;
DROP TABLE IF EXISTS clc;
DROP TABLE IF EXISTS cfs;
DROP TABLE IF EXISTS cf;
DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r_mt;
DROP TABLE IF EXISTS r300;
DROP TABLE IF EXISTS r20k;
DROP TABLE IF EXISTS cws;
DROP TABLE IF EXISTS rws;

CREATE TABLE c (id UInt64, v UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024;
INSERT INTO c SELECT number, number % 7, toString(number % 1000) FROM numbers(200000);
CREATE TABLE cn (n Nullable(UInt64), v UInt64) ENGINE = MergeTree ORDER BY n SETTINGS index_granularity = 1024, allow_nullable_key = 1;
INSERT INTO cn SELECT if(number % 10 = 0, NULL, number), number % 7 FROM numbers(200000);
CREATE TABLE cs (s String, v UInt64) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1024;
INSERT INTO cs SELECT toString(number), number % 7 FROM numbers(200000);
CREATE TABLE clc (lc LowCardinality(String), v UInt64) ENGINE = MergeTree ORDER BY lc SETTINGS index_granularity = 1024;
INSERT INTO clc SELECT toString(number % 5000), number % 7 FROM numbers(200000);
CREATE TABLE cfs (x FixedString(3), i UInt8) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO cfs VALUES ('a', 1), ('ab', 1), ('a\0b', 1), ('abc', 1), ('', 1);
CREATE TABLE cf (f Float64) ENGINE = MergeTree ORDER BY f SETTINGS index_granularity = 1;
INSERT INTO cf VALUES (-0.), (0.), (nan), (-nan), (1.);
CREATE TABLE r300 (k UInt64) ENGINE = Memory;
INSERT INTO r300 SELECT number * 997 FROM numbers(300);
CREATE TABLE r20k (k UInt64) ENGINE = Memory;
INSERT INTO r20k SELECT number + 50000 FROM numbers(20000);
CREATE TABLE cws (s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1024;
INSERT INTO cws SELECT concat(repeat('x', 120), toString(number)) FROM numbers(100000);
CREATE TABLE rws (s String) ENGINE = Memory;
INSERT INTO rws SELECT concat(repeat('x', 120), toString(number * 13)) FROM numbers(8000);

SELECT '-- same result with and without the filter';

SELECT 'inner all', count(), sum(cityHash64(c.id, c.v, c.s, r.t)) FROM c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (77777, 4), (199999, 5), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'inner all', count(), sum(cityHash64(c.id, c.v, c.s, r.t)) FROM c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (77777, 4), (199999, 5), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'inner any', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (77777, 4), (199999, 5), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'inner any', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (77777, 4), (199999, 5), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'right all, join_use_nulls', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 1;
SELECT 'right all, join_use_nulls', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 1, enable_join_runtime_filters = 0;

SELECT 'right any', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'right any', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'right any partial_merge first', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'partial_merge,full_sorting_merge';
SELECT 'right any partial_merge first', count(), sum(cityHash64(c.id, c.v, c.s, r.k, r.t)) FROM c RIGHT ANY JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (3, 2), (1024, 3), (500000, 6))) AS r ON c.id = r.k SETTINGS join_algorithm = 'partial_merge,full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'using, join_use_nulls', count(), sum(cityHash64(id, c.v, c.s, r.t)) FROM c INNER JOIN (SELECT k AS id, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (500000, 6))) AS r USING (id) SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 1;
SELECT 'using, join_use_nulls', count(), sum(cityHash64(id, c.v, c.s, r.t)) FROM c INNER JOIN (SELECT k AS id, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (500000, 6))) AS r USING (id) SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 1, enable_join_runtime_filters = 0;

SELECT 'left filter', count(), sum(cityHash64(c.id, c.v, r.t)) FROM (SELECT * FROM c WHERE v != 3) AS c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (77777, 4))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'left filter', count(), sum(cityHash64(c.id, c.v, r.t)) FROM (SELECT * FROM c WHERE v != 3) AS c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (1024, 3), (77777, 4))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'nullable', count(), sum(cityHash64(cn.n, cn.v)) FROM cn INNER JOIN (SELECT k FROM Values('k Nullable(UInt64)', (NULL), (0), (10), (11), (199999), (NULL))) AS r ON cn.n = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'nullable', count(), sum(cityHash64(cn.n, cn.v)) FROM cn INNER JOIN (SELECT k FROM Values('k Nullable(UInt64)', (NULL), (0), (10), (11), (199999), (NULL))) AS r ON cn.n = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'string', count(), sum(cityHash64(cs.s, cs.v)) FROM cs INNER JOIN (SELECT k FROM Values('k String', ('1'), ('100000'), ('199999'), ('x'), (''))) AS r ON cs.s = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'string', count(), sum(cityHash64(cs.s, cs.v)) FROM cs INNER JOIN (SELECT k FROM Values('k String', ('1'), ('100000'), ('199999'), ('x'), (''))) AS r ON cs.s = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'low cardinality', count(), sum(cityHash64(clc.lc, clc.v)) FROM clc INNER JOIN (SELECT k FROM Values('k String', ('1'), ('4999'), ('5000'))) AS r ON clc.lc = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'low cardinality', count(), sum(cityHash64(clc.lc, clc.v)) FROM clc INNER JOIN (SELECT k FROM Values('k String', ('1'), ('4999'), ('5000'))) AS r ON clc.lc = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'two keys', count(), sum(cityHash64(c.id, c.v)) FROM c INNER JOIN (SELECT k, s2 FROM Values('k UInt64, s2 String', (1001, '1'), (1002, '1'), (2002, '2'), (199999, '999'))) AS r ON c.id = r.k AND c.s = r.s2 SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'two keys', count(), sum(cityHash64(c.id, c.v)) FROM c INNER JOIN (SELECT k, s2 FROM Values('k UInt64, s2 String', (1001, '1'), (1002, '1'), (2002, '2'), (199999, '999'))) AS r ON c.id = r.k AND c.s = r.s2 SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'fixed string vs string', count(), sum(cityHash64(cfs.x, r.y)) FROM cfs INNER JOIN (SELECT y FROM Values('y String', ('a'), ('a\0\0'), ('a\0\0\0\0'), ('a\0b'), ('abcd'), (''), ('\0\0\0\0'), ('ab'), ('ab\0\0'), ('abd'))) AS r ON cfs.x = r.y SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'fixed string vs string', count(), sum(cityHash64(cfs.x, r.y)) FROM cfs INNER JOIN (SELECT y FROM Values('y String', ('a'), ('a\0\0'), ('a\0\0\0\0'), ('a\0b'), ('abcd'), (''), ('\0\0\0\0'), ('ab'), ('ab\0\0'), ('abd'))) AS r ON cfs.x = r.y SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'wide strings', count(), sum(cityHash64(cws.s)) FROM cws INNER JOIN rws AS r ON cws.s = r.s SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'wide strings', count(), sum(cityHash64(cws.s)) FROM cws INNER JOIN rws AS r ON cws.s = r.s SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'float', count() FROM cf INNER JOIN (SELECT f2 FROM Values('f2 Float64', (0.), (nan))) AS r ON cf.f = r.f2 SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'float', count() FROM cf INNER JOIN (SELECT f2 FROM Values('f2 Float64', (0.), (nan))) AS r ON cf.f = r.f2 SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;
SELECT 'float key between two keys', count() FROM c INNER JOIN (SELECT k, f2, v2 FROM Values('k UInt64, f2 Float64, v2 UInt64', (3, 3., 3), (10, 10., 3))) AS r ON c.id = r.k AND toFloat64(c.id) = r.f2 AND c.v = r.v2 SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_bloom_filter_built_by_join = 'forced';
SELECT 'float key between two keys', count() FROM c INNER JOIN (SELECT k, f2, v2 FROM Values('k UInt64, f2 Float64, v2 UInt64', (3, 3., 3), (10, 10., 3))) AS r ON c.id = r.k AND toFloat64(c.id) = r.f2 AND c.v = r.v2 SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_bloom_filter_built_by_join = 'forced', enable_join_runtime_filters = 0;

SELECT 'residual condition', count(), sum(cityHash64(c.id, c.v, r.t)) FROM c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (5, 6), (1024, 3), (77777, 4))) AS r ON c.id = r.k AND c.v > r.t SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'residual condition', count(), sum(cityHash64(c.id, c.v, r.t)) FROM c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1), (5, 6), (1024, 3), (77777, 4))) AS r ON c.id = r.k AND c.v > r.t SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

-- More rows than `join_runtime_filter_max_right_rows_for_full_sorting_merge`: no filter.
SELECT 'more rows than the limit', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r20k AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'more rows than the limit', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r20k AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'parallel_full_sorting_merge', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'parallel_full_sorting_merge';
SELECT 'parallel_full_sorting_merge', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'parallel_full_sorting_merge', enable_join_runtime_filters = 0;

SELECT 'max_threads = 1', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1;
SELECT 'max_threads = 1', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, enable_join_runtime_filters = 0;

SELECT 'external sort', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0;
SELECT 'external sort', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_bytes_before_external_sort = 1, max_bytes_ratio_before_external_sort = 0, enable_join_runtime_filters = 0;

-- `full_sorting_merge` does not run these, the next algorithm does.
SELECT 'left semi', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c LEFT SEMI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge';
SELECT 'left semi', count(), sum(cityHash64(c.id, c.v, c.s)) FROM c LEFT SEMI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge', enable_join_runtime_filters = 0;
SELECT 'right semi', count(), sum(cityHash64(r.k)) FROM c RIGHT SEMI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge';
SELECT 'right semi', count(), sum(cityHash64(r.k)) FROM c RIGHT SEMI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge', enable_join_runtime_filters = 0;
SELECT 'right anti', count(), sum(cityHash64(r.k)) FROM c RIGHT ANTI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge';
SELECT 'right anti', count(), sum(cityHash64(r.k)) FROM c RIGHT ANTI JOIN (SELECT k FROM Values('k UInt64', (3), (1024), (500000))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge', enable_join_runtime_filters = 0;

-- The plans and the counters below depend on how parallel replicas split the left side.
SET enable_parallel_replicas = 0;

SELECT '-- planned';

CREATE TABLE r_mt (k UInt64, t UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO r_mt VALUES (3, 1), (1024, 3);

SELECT 'inner all', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'inner all', trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%Algorithm:%';
SELECT 'inner any', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER ANY JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'right all', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c RIGHT JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'right any', count() FROM (EXPLAIN actions = 1 SELECT count(c.v) FROM c RIGHT ANY JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'parallel_full_sorting_merge', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'parallel_full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'two keys', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k, s2 FROM Values('k UInt64, s2 String', (1001, '1'))) AS r ON c.id = r.k AND c.s = r.s2 SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'wide strings', count() FROM (EXPLAIN actions = 1 SELECT count() FROM cws INNER JOIN rws AS r ON cws.s = r.s SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'float and integer keys', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k, f2 FROM Values('k UInt64, f2 Float64', (3, 3.))) AS r ON c.id = r.k AND toFloat64(c.v) = r.f2 SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'float key between two keys planned', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k, f2, v2 FROM Values('k UInt64, f2 Float64, v2 UInt64', (3, 3., 3), (10, 10., 3))) AS r ON c.id = r.k AND toFloat64(c.id) = r.f2 AND c.v = r.v2 SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_bloom_filter_built_by_join = 'forced') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'float key', count() FROM (EXPLAIN actions = 1 SELECT count() FROM cf INNER JOIN (SELECT f2 FROM Values('f2 Float64', (0.))) AS r ON cf.f = r.f2 SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'dynamic key', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k::Dynamic AS k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', allow_dynamic_type_in_join_keys = 1) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'dynamic and string keys', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k::Dynamic AS k, s2 FROM Values('k UInt64, s2 String', (3, '3'), (1024, '24'))) AS r ON c.id = r.k AND c.s = r.s2 SETTINGS join_algorithm = 'full_sorting_merge', allow_dynamic_type_in_join_keys = 1) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'MergeTree on both sides', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN r_mt AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'residual condition', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k, t FROM Values('k UInt64, t UInt64', (3, 1))) AS r ON c.id = r.k AND c.v > r.t SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'left semi', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c LEFT SEMI JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'right anti', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c RIGHT ANTI JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'left anti', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c LEFT ANTI JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,prefer_partial_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'partial_merge first', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'partial_merge,full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'partial_merge first right any', count() FROM (EXPLAIN actions = 1 SELECT count(c.v) FROM c RIGHT ANY JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'partial_merge,full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'hash after full_sorting_merge', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,hash') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'hash after full_sorting_merge', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge,hash') WHERE explain ILIKE '%Algorithm:%HashJoin%';
SELECT 'memory right side', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN r300 AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'direct first', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'direct,full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'inequality first', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'inequality,full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
-- Without a spill threshold `grace_hash` is passed over.
SELECT 'grace_hash first', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'grace_hash,full_sorting_merge', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 0) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'grace_hash first', trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'grace_hash,full_sorting_merge', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 0) WHERE explain ILIKE '%Algorithm:%';
SELECT 'memory left side', count() FROM (EXPLAIN actions = 1 SELECT count() FROM r300 AS m INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON m.k = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'no row count', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT number AS k FROM numbers(2)) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'more rows than the limit', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN r20k AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'at the limit', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_filter_max_right_rows_for_full_sorting_merge = 2) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'over the limit', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_filter_max_right_rows_for_full_sorting_merge = 1) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'limit 0', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_filter_max_right_rows_for_full_sorting_merge = 0) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'exact values limit below the row count', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM Values('k UInt64', (3), (1024))) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', join_runtime_filter_exact_values_limit = 1) WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'array join right side', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT arrayJoin([3, 1024]) AS k) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'limit with ties', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM r300 ORDER BY k LIMIT 2 WITH TIES) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'limit', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM r20k LIMIT 2) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
SELECT 'filtered right side', count() FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT k FROM r300 WHERE k > 1000) AS r ON c.id = r.k SETTINGS join_algorithm = 'full_sorting_merge') WHERE explain ILIKE '%BuildRuntimeFilter%';
-- The table of a materialized CTE (referenced twice, so not inlined) is filled during the query.
SELECT 'materialized cte', count() FROM (EXPLAIN actions = 1 WITH r AS MATERIALIZED (SELECT k FROM Values('k UInt64', (3), (1024))) SELECT count() FROM c INNER JOIN r ON c.id = r.k WHERE c.v IN (SELECT k FROM r) SETTINGS join_algorithm = 'full_sorting_merge', enable_materialized_cte = 1) WHERE explain ILIKE '%BuildRuntimeFilter%';
-- A declined filter leaves the plan as it is: the join does not read the column of the key expression.
SELECT 'declined float key expression', countIf(match(explain, 'Input \\(left\\):(.*, )?s(,|$)')), countIf(explain ILIKE '%BuildRuntimeFilter%') FROM (EXPLAIN actions = 1 SELECT count() FROM c INNER JOIN (SELECT f2 FROM Values('f2 Float64', (1.), (2.))) AS r ON toFloat64OrZero(c.s) = r.f2 SETTINGS join_algorithm = 'full_sorting_merge', query_plan_remove_unused_columns = 1);
SELECT 'wide strings kind', replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '') FROM (EXPLAIN ANALYZE SELECT count() FROM cws INNER JOIN rws AS r ON cws.s = r.s SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1) WHERE explain LIKE '%Runtime filter (%';

SELECT '-- pruned';

CREATE TABLE l (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;
INSERT INTO l SELECT number FROM numbers(2000000);
OPTIMIZE TABLE l FINAL;

-- The query of issue #55058 without its `WHERE`. Its keys are in the first granule, so the join may end before anything is pruned.
SELECT * FROM l INNER JOIN (SELECT id AS id2, t FROM Values('id UInt64, t UInt64', (4, 1), (1, 2), (1, 3), (1, 4), (1, 5))) AS t2 ON l.id = t2.id2 ORDER BY t SETTINGS join_algorithm = 'full_sorting_merge';
-- Without virtual rows the left side reads ahead before the filter is complete. The rows read before a deferred pruning grow with `max_block_size`.
SELECT count() FROM l INNER JOIN (SELECT k FROM Values('k UInt64', (1), (222223), (444445), (666667), (888889), (1111111), (1333333), (1555555), (1777777), (1999999))) AS r ON l.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 2, read_in_order_use_virtual_row = 1, max_block_size = 8192, log_comment = '05898_spread';
-- The right side completes after the index of the left part is read, and the left side is not read ahead of the merge: only the tasks already reading the part can prune it.
SELECT count() FROM l INNER JOIN (SELECT k + 0 * sleepEachRow(0.1) AS k FROM Values('k UInt64', (1), (999999), (1999999))) AS r ON l.id = r.k SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 2, read_in_order_use_virtual_row = 1, prefer_external_sort_block_bytes = 1, max_block_size = 8192, log_comment = '05898_deferred';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFilterGranulesDropped'] > 0, read_rows < 1000000,
    ProfileEvents['RuntimeFilterGranulesDropped'] <= ProfileEvents['RuntimeFilterGranulesConsidered']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05898_deferred', '05898_spread')
ORDER BY log_comment;
-- The two streams read `l` in order as two pieces, both started before the filter is ready: the part is built again once.
SELECT log_comment, ProfileEvents['RuntimeFilterIndexReadResultRebuilds']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05898_deferred';

-- A stateful function of the left side: the filter must not prune the rows it numbers.
SELECT 'stateful left side', count() FROM (SELECT id, rowNumberInAllBlocks() AS n FROM l) AS l INNER JOIN (SELECT id + 0 * sleepEachRow(0.1) AS id, n FROM Values('id UInt64, n UInt64', (1999999, 1999999))) AS r ON l.id = r.id AND l.n = r.n SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, prefer_external_sort_block_bytes = 1, read_in_order_use_virtual_row = 1;
SELECT 'stateful left side', count() FROM (SELECT id, rowNumberInAllBlocks() AS n FROM l) AS l INNER JOIN (SELECT id + 0 * sleepEachRow(0.1) AS id, n FROM Values('id UInt64, n UInt64', (1999999, 1999999))) AS r ON l.id = r.id AND l.n = r.n SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, prefer_external_sort_block_bytes = 1, read_in_order_use_virtual_row = 1, enable_join_runtime_filters = 0;

DROP TABLE c;
DROP TABLE cn;
DROP TABLE cs;
DROP TABLE clc;
DROP TABLE cfs;
DROP TABLE cf;
DROP TABLE l;
DROP TABLE r_mt;
DROP TABLE r300;
DROP TABLE r20k;
DROP TABLE cws;
DROP TABLE rws;
