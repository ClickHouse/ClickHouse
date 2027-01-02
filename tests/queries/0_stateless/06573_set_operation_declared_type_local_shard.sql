-- Tags: shard

-- A `UInt64` constant that fits into `Int64` has the common type `Int64` with a negative constant. The query text
-- for a local shard has only the type name `UInt64`, whose common type with a negative constant is a `Variant`.
-- A set operation over the shard must have the type that the query declares.

SET enable_analyzer = 1;
SET prefer_localhost_replica = 1;
SET use_variant_as_common_type = 1;

DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_local;

CREATE TABLE t_local (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_local VALUES (1);
CREATE TABLE t_dist AS t_local ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_local);

SELECT 'cluster';
SELECT max(a) FROM (SELECT toNullable(-1) AS a UNION ALL SELECT max(toNullable(5000000000000000000)) AS a FROM cluster('test_shard_localhost', system.one));

SELECT 'Distributed table';
SELECT sum(a), max(a), min(a) FROM (SELECT -1 AS a UNION ALL SELECT max((SELECT 5000000000)) AS a FROM t_dist);

SELECT 'without Variant as the common type';
SELECT max(a) FROM (SELECT toNullable(-1) AS a UNION ALL SELECT max(toNullable(5000000000000000000)) AS a FROM cluster('test_shard_localhost', system.one))
SETTINGS use_variant_as_common_type = 0;

SELECT 'INTERSECT';
SELECT max(toNullable(5000000000000000000)) AS a FROM cluster('test_shard_localhost', system.one)
INTERSECT
SELECT toInt64(5000000000000000000) AS a
FORMAT TSVWithNamesAndTypes;

-- The shard gets the same text as for `toNullable(5000000000)`, but here the declared type is a `Variant`.
SELECT 'explicit UInt64';
SELECT arraySort(groupArray((variantType(a), toString(a))))
FROM (SELECT toNullable(-1) AS a UNION ALL SELECT max(toNullable(toUInt64(5000000000))) AS a FROM cluster('test_shard_localhost', system.one));

DROP TABLE t_dist;
DROP TABLE t_local;
