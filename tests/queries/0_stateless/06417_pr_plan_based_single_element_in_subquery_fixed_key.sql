-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- A one-element `IN (subquery)` set on a sorting key column fixes that column for read in order. Plan-based parallel
-- replicas ship that set to the replicas as its values. The initiator's local read must decide the read order as the
-- replicas do, or both announce different modes to the coordinator: `Coordination mode mismatch`.

DROP TABLE IF EXISTS t_filter;
DROP TABLE IF EXISTS t_data;
DROP TABLE IF EXISTS t_asc;
DROP TABLE IF EXISTS t_two;
DROP TABLE IF EXISTS t_bool;
DROP TABLE IF EXISTS f_bool;
DROP TABLE IF EXISTS t_rawbool;
DROP TABLE IF EXISTS t_null;
DROP TABLE IF EXISTS f_null;
DROP TABLE IF EXISTS t_zero;
DROP TABLE IF EXISTS t_tuple_zero;

CREATE TABLE t_filter (key UInt64) ENGINE = Memory AS SELECT 3 UNION ALL SELECT 23;

-- Many marks of the fixed key, so that the remote replicas announce while the local read is still going.
CREATE TABLE t_data (key UInt64, val String) ENGINE = MergeTree ORDER BY key DESC
    SETTINGS allow_experimental_reverse_key = 1, index_granularity = 64;
INSERT INTO t_data SELECT number, 'x' FROM numbers(100);
INSERT INTO t_data SELECT 3, toString(number) FROM numbers(100000);

CREATE TABLE t_asc (key UInt64, val String) ENGINE = MergeTree ORDER BY key SETTINGS index_granularity = 64;
INSERT INTO t_asc SELECT number, 'x' FROM numbers(100);
INSERT INTO t_asc SELECT 3, toString(number) FROM numbers(100000);

CREATE TABLE t_two (k1 UInt64, k2 UInt64, val String) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 64;
INSERT INTO t_two SELECT number, number, 'x' FROM numbers(100);
INSERT INTO t_two SELECT 3, number, toString(number) FROM numbers(1000);

CREATE TABLE t_bool (k UInt8, v String) ENGINE = MergeTree ORDER BY k DESC
    SETTINGS allow_experimental_reverse_key = 1, index_granularity = 64;
INSERT INTO t_bool SELECT 1, toString(number) FROM numbers(20000);
INSERT INTO t_bool SELECT 2, toString(number) FROM numbers(20000);
CREATE TABLE f_bool (b Bool) ENGINE = Memory AS SELECT true;

CREATE TABLE t_rawbool (b Bool) ENGINE = MergeTree ORDER BY b DESC
    SETTINGS allow_experimental_reverse_key = 1, index_granularity = 8192;
INSERT INTO t_rawbool SELECT reinterpret(toUInt8(if(number < 64, 2, 1)), 'Bool') FROM numbers(128);

CREATE TABLE t_null (key Nullable(UInt64), val String) ENGINE = MergeTree ORDER BY key
    SETTINGS allow_nullable_key = 1, index_granularity = 64;
INSERT INTO t_null SELECT NULL, toString(number) FROM numbers(20000);
INSERT INTO t_null SELECT number, 'x' FROM numbers(100);
CREATE TABLE f_null (k Nullable(UInt64)) ENGINE = Memory AS SELECT NULL UNION ALL SELECT 23;

-- Both signs of zero, which `1 / f` tells apart.
CREATE TABLE t_zero (f Float64) ENGINE = MergeTree ORDER BY (1 / f);
INSERT INTO t_zero VALUES (0.), (-0.);
CREATE TABLE t_tuple_zero (t Tuple(Float64)) ENGINE = MergeTree ORDER BY (1 / t.1);
INSERT INTO t_tuple_zero VALUES (tuple(0.)), (tuple(-0.));

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, automatic_parallel_replicas_mode = 0,
    optimize_read_in_order = 1;
SET explain_query_plan_default = 'legacy';

-- `ORDER BY key` over a `DESC` key. The `IN` in a subquery under the `ORDER BY`, and in the query itself; `GLOBAL` and not.
SELECT key, val FROM (SELECT * FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3)) ORDER BY key FORMAT Null;
SELECT key, val FROM (SELECT * FROM t_data WHERE key IN (SELECT * FROM t_filter WHERE key = 3)) ORDER BY key FORMAT Null;
SELECT key, val FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key FORMAT Null;
SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key FORMAT Null;

SELECT key, count(), uniqExact(val)
FROM (SELECT key, val FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key LIMIT 1000000)
GROUP BY key;

-- The plan is distributed, and the local read is forward for the one-element set, as on the replicas.
SELECT count() > 0 FROM (
    EXPLAIN SELECT key, val FROM (SELECT * FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3)) ORDER BY key
) WHERE explain ILIKE '%ReadFromParallelReplicas%';
SELECT count() > 0 FROM (
    EXPLAIN SELECT key, val FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key
) WHERE explain ILIKE '%ReadFromParallelReplicas%';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_data WHERE key GLOBAL IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key
) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key
) WHERE explain ILIKE '%ReadType%';

-- Controls: a two-element set fixes nothing, and `ORDER BY key DESC` reads forward anyway.
SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter) ORDER BY key FORMAT Null;
SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key DESC FORMAT Null;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter) ORDER BY key
) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_data WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key DESC
) WHERE explain ILIKE '%ReadType%';

-- No reverse key: `ORDER BY key DESC` over an `ASC` key, and the fixed column as a key prefix.
SELECT key, val FROM t_asc WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key DESC FORMAT Null;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_asc WHERE key IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY key DESC
) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT k1, k2, val FROM t_two WHERE k1 IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY k2
) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT k1, k2, val FROM t_two WHERE k1 IN (SELECT * FROM t_filter WHERE key = 3) ORDER BY k2 DESC
) WHERE explain ILIKE '%ReadType%';

-- A `Bool` set does not fix a `UInt8` key: both 1 and 2 convert to `true`.
SELECT k FROM t_bool WHERE k IN (SELECT b FROM f_bool) ORDER BY k LIMIT 1;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT k FROM t_bool WHERE k IN (SELECT b FROM f_bool) ORDER BY k LIMIT 1
) WHERE explain ILIKE '%ReadType%';

-- A `Bool` set does not fix a `Bool` key either: `IN` casts the probe to `Bool`, so the raw bytes 1 and 2 both match.
SELECT reinterpret(b, 'UInt8') FROM t_rawbool WHERE b IN (SELECT true) ORDER BY b LIMIT 1;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT b FROM t_rawbool WHERE b IN (SELECT true) ORDER BY b LIMIT 1
) WHERE explain ILIKE '%ReadType%';
SELECT reinterpret(b, 'UInt8') FROM t_rawbool WHERE b IN (true) ORDER BY b LIMIT 1 SETTINGS enable_parallel_replicas = 0;

-- A float zero does not fix the key: `IN` matches both signs of zero, also inside `Nullable` and `Tuple`.
SELECT 1 / f FROM t_zero WHERE f IN (SELECT 0.) ORDER BY 1 / f DESC LIMIT 1;
SELECT 1 / f FROM t_zero WHERE f IN (SELECT toNullable(-0.)) ORDER BY 1 / f DESC LIMIT 1;
SELECT 1 / t.1 FROM t_tuple_zero WHERE t IN (SELECT tuple(0.)) ORDER BY 1 / t.1 DESC LIMIT 1;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT 1 / f FROM t_zero WHERE f IN (SELECT 0.) ORDER BY 1 / f DESC LIMIT 1
) WHERE explain ILIKE '%ReadType%';
SELECT 1 / f FROM t_zero WHERE f IN (0.) ORDER BY 1 / f DESC LIMIT 1 SETTINGS enable_parallel_replicas = 0;

-- A `NULL` element fixes the key, as on the replicas.
SET transform_null_in = 1;
SELECT key, val FROM t_null WHERE key IN (SELECT k FROM f_null WHERE k IS NULL) ORDER BY key DESC FORMAT Null;
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT key, val FROM t_null WHERE key IN (SELECT k FROM f_null WHERE k IS NULL) ORDER BY key DESC
) WHERE explain ILIKE '%ReadType%';
SELECT reinterpret(b, 'UInt8') FROM t_rawbool WHERE b IN (SELECT true) ORDER BY b LIMIT 1;
-- The replicas rebuild the set under the `transform_null_in` of the inner read, so a `Bool` set fixes nothing here either.
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT b FROM (SELECT b FROM t_rawbool SETTINGS transform_null_in = 0) WHERE b IN (SELECT true) ORDER BY b LIMIT 1
) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_filter;
DROP TABLE t_data;
DROP TABLE t_asc;
DROP TABLE t_two;
DROP TABLE t_bool;
DROP TABLE f_bool;
DROP TABLE t_rawbool;
DROP TABLE t_null;
DROP TABLE f_null;
DROP TABLE t_zero;
DROP TABLE t_tuple_zero;
