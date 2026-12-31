-- A comparison constant holding a NULL inside an `Array` or a `Map` must not prune a granule or a part whose
-- rows match it: the row-level comparison puts the nested NULL after every value, while the key range
-- built from the constant compared it in `Field` order, before every value.

DROP TABLE IF EXISTS t_skip;
CREATE TABLE t_skip
(
    id UInt32,
    a Array(Nullable(Float64)),
    INDEX i_minmax a TYPE minmax GRANULARITY 1,
    INDEX i_set a TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
-- One mark: the minimum is `[1, 5]`, the other row holds the NULL.
INSERT INTO t_skip VALUES (1, [1., 5.]), (2, [1., NULL]);

SELECT 'skip index';
SELECT count() FROM t_skip WHERE a = [1., NULL];
SELECT count() FROM t_skip WHERE a < [1., NULL];
SELECT count() FROM t_skip WHERE a <= [1., NULL];
SELECT count() FROM t_skip WHERE a > [1., NULL];
SELECT count() FROM t_skip WHERE a = [1., NULL] SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_skip WHERE a < [1., NULL] SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_skip WHERE a <= [1., NULL] SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_skip WHERE a > [1., NULL] SETTINGS use_skip_indexes = 0;

DROP TABLE IF EXISTS t_pk;
CREATE TABLE t_pk (id UInt32, a Array(Nullable(Float64)))
ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_pk VALUES (1, [1., 5.]), (2, [1., NULL]), (3, [2.]);

SELECT 'primary key';
SELECT count() FROM t_pk WHERE a = [1., NULL];
SELECT count() FROM t_pk WHERE a < [1., NULL];
SELECT count() FROM t_pk WHERE a = [1., NULL] SETTINGS use_primary_key = 0;
SELECT count() FROM t_pk WHERE a < [1., NULL] SETTINGS use_primary_key = 0;

DROP TABLE IF EXISTS t_partition;
CREATE TABLE t_partition (id UInt32, a Array(Nullable(Float64)))
ENGINE = MergeTree PARTITION BY a ORDER BY id SETTINGS allow_nullable_key = 1;
INSERT INTO t_partition VALUES (1, [1., 5.]), (2, [1., NULL]);

SELECT 'partition';
SELECT count() FROM t_partition WHERE a = [1., NULL];
SELECT count() FROM t_partition WHERE a < [1., NULL];
SELECT count() FROM t_partition WHERE a = [1., NULL] SETTINGS use_partition_pruning = 0;
SELECT count() FROM t_partition WHERE a < [1., NULL] SETTINGS use_partition_pruning = 0;

DROP TABLE IF EXISTS t_map;
CREATE TABLE t_map (id UInt32, m Map(String, Nullable(UInt32)), INDEX i_minmax m TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO t_map VALUES (1, map('a', 5)), (2, map('a', NULL));

SELECT 'map';
SELECT count() FROM t_map WHERE m = map('a', NULL);
SELECT count() FROM t_map WHERE m < map('a', NULL);
SELECT count() FROM t_map WHERE m = map('a', NULL) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_map WHERE m < map('a', NULL) SETTINGS use_skip_indexes = 0;

DROP TABLE t_skip;
DROP TABLE t_pk;
DROP TABLE t_partition;
DROP TABLE t_map;
