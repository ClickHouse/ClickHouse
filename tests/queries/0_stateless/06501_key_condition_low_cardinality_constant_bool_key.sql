-- A LowCardinality constant is compared with the key by its value, like a plain one.

SET use_query_condition_cache = 0;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;

DROP TABLE IF EXISTS t_pk;
DROP TABLE IF EXISTS t_partition;
DROP TABLE IF EXISTS t_minmax;
DROP TABLE IF EXISTS t_nullable;

CREATE TABLE t_pk (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1;
CREATE TABLE t_partition (b Bool) ENGINE = MergeTree PARTITION BY b ORDER BY tuple();
CREATE TABLE t_minmax (b Bool, INDEX i b TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE t_nullable (b Nullable(Bool)) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1, allow_nullable_key = 1;

-- Two `true` rows: with any sorting direction of the key, one granule has only `true`.
INSERT INTO t_pk VALUES (false), (true), (true);
INSERT INTO t_partition VALUES (false), (true), (true);
INSERT INTO t_minmax VALUES (false), (true), (true);
INSERT INTO t_nullable VALUES (false), (true), (true), (NULL);

SELECT 'primary key',
    (SELECT count() FROM t_pk WHERE b != toLowCardinality(2)),
    (SELECT count() FROM t_pk WHERE b < toLowCardinality(2)),
    (SELECT count() FROM t_pk WHERE b = toLowCardinality(2)),
    (SELECT count() FROM t_pk WHERE b >= toLowCardinality(2));

SELECT 'partition key',
    (SELECT count() FROM t_partition WHERE b != toLowCardinality(2)),
    (SELECT count() FROM t_partition WHERE b < toLowCardinality(2)),
    (SELECT count() FROM t_partition WHERE b = toLowCardinality(2)),
    (SELECT count() FROM t_partition WHERE b >= toLowCardinality(2));

SELECT 'minmax index',
    (SELECT count() FROM t_minmax WHERE b != toLowCardinality(2)),
    (SELECT count() FROM t_minmax WHERE b < toLowCardinality(2)),
    (SELECT count() FROM t_minmax WHERE b = toLowCardinality(2)),
    (SELECT count() FROM t_minmax WHERE b >= toLowCardinality(2));

SELECT 'nullable primary key',
    (SELECT count() FROM t_nullable WHERE b != toLowCardinality(2)),
    (SELECT count() FROM t_nullable WHERE b < toLowCardinality(2)),
    (SELECT count() FROM t_nullable WHERE b = toLowCardinality(2)),
    (SELECT count() FROM t_nullable WHERE b >= toLowCardinality(2));

SELECT 'nullable primary key, null-safe',
    (SELECT count() FROM t_nullable WHERE b <=> toLowCardinality(2)),
    (SELECT countIf(b <=> toLowCardinality(2)) FROM t_nullable),
    (SELECT count() FROM t_nullable WHERE isDistinctFrom(b, toLowCardinality(2))),
    (SELECT countIf(isDistinctFrom(b, toLowCardinality(2))) FROM t_nullable);

DROP TABLE t_pk;
DROP TABLE t_partition;
DROP TABLE t_minmax;
DROP TABLE t_nullable;
