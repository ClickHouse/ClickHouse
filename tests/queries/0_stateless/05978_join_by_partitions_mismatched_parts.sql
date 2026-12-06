-- `query_plan_join_shard_by_partitions` joins the partitions with the same ID of two tables and does not
-- read a partition which only one of them has. It must not be applied if a part is not in the partition
-- which the current partition key gives for its rows: the rows with equal join keys are then in different
-- partitions.

SET enable_analyzer = 1;
SET max_threads = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_join_shard_by_pk_ranges = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET join_algorithm = 'hash';

DROP TABLE IF EXISTS jbp_l;
DROP TABLE IF EXISTS jbp_r;

SELECT 'a function of an enum which became a number';

-- `MODIFY COLUMN` from `Enum8` to `Int8` is allowed for a column of the partition key and does not move
-- the rows: the parts written before it stay in the partitions of the names of the enum.
CREATE TABLE jbp_l (e Enum8('a' = 1, 'b' = 2, 'c' = 3)) ENGINE = MergeTree PARTITION BY toString(e) ORDER BY tuple();
INSERT INTO jbp_l VALUES ('a'), ('b'), ('c');
ALTER TABLE jbp_l MODIFY COLUMN e Int8;
INSERT INTO jbp_l VALUES (1), (2);
CREATE TABLE jbp_r (e Int8) ENGINE = MergeTree PARTITION BY toString(e) ORDER BY tuple();
INSERT INTO jbp_r VALUES (1), (2), (3);

SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l LEFT ANTI JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;

-- A merge rewrites a part with the new type of the column and keeps its partition.
OPTIMIZE TABLE jbp_l FINAL;
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l FULL JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;

DROP TABLE jbp_l;
DROP TABLE jbp_r;

SELECT 'an enum which became a number';

-- The partition of an enum is the partition of its number, so the join is sharded.
CREATE TABLE jbp_l (e Enum8('a' = 1, 'b' = 2, 'c' = 3)) ENGINE = MergeTree PARTITION BY e ORDER BY tuple();
INSERT INTO jbp_l VALUES ('a'), ('b'), ('c');
ALTER TABLE jbp_l MODIFY COLUMN e Int8;
INSERT INTO jbp_l VALUES (1), (2);
CREATE TABLE jbp_r (e Int8) ENGINE = MergeTree PARTITION BY e ORDER BY tuple();
INSERT INTO jbp_r VALUES (1), (2), (3);

SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;

DROP TABLE jbp_l;
DROP TABLE jbp_r;

SELECT 'a partition key which depends on the type of a column';

-- `MODIFY COLUMN` which adds a value to an enum is allowed for a column of the partition key as well.
-- The parts written before it are in the partitions computed with the old name of the type. The types
-- and the partition keys of the two tables are the same now, only the parts tell that their partitions
-- do not match.
CREATE TABLE jbp_l (e Enum8('a' = 1, 'b' = 2)) ENGINE = MergeTree PARTITION BY concat(toString(e), toTypeName(e)) ORDER BY tuple();
INSERT INTO jbp_l VALUES ('a'), ('b');
ALTER TABLE jbp_l MODIFY COLUMN e Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4);
INSERT INTO jbp_l VALUES ('c'), ('d');
CREATE TABLE jbp_r (e Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = 4)) ENGINE = MergeTree PARTITION BY concat(toString(e), toTypeName(e)) ORDER BY tuple();
INSERT INTO jbp_r VALUES ('a'), ('b'), ('c'), ('d');

SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l RIGHT ANTI JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l RIGHT ANTI JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;

-- Without the old parts the partitions of both tables are the ones of the partition key.
TRUNCATE TABLE jbp_l;
INSERT INTO jbp_l VALUES ('a'), ('b'), ('c'), ('d');
SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.e = r.e SETTINGS query_plan_join_shard_by_partitions = 1;

DROP TABLE jbp_l;
DROP TABLE jbp_r;

SELECT 'parts loaded from disk';

-- The partition and the smallest and the largest values of a part are read from its files.
CREATE TABLE jbp_l (d Date, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY (toYYYYMM(d), k % 2) ORDER BY v;
CREATE TABLE jbp_r (d Date, k UInt32, w UInt64) ENGINE = MergeTree PARTITION BY (toYYYYMM(d), k % 2) ORDER BY w;
INSERT INTO jbp_l SELECT toDate('2026-01-01') + number % 90, number % 7, number FROM numbers(1000);
INSERT INTO jbp_r SELECT toDate('2026-02-01') + number % 90, number % 5, number FROM numbers(1000);
ALTER TABLE jbp_l DETACH PARTITION ALL;
ALTER TABLE jbp_l ATTACH PARTITION ALL;

SELECT arraySort(extractAll(explain, '__table\\d+\\.\\w+')) FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count(), sum(cityHash64(l.d, l.k, v, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count(), sum(cityHash64(l.d, l.k, v, w)) FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.d = r.d AND l.k = r.k SETTINGS query_plan_join_shard_by_partitions = 1;

DROP TABLE jbp_l;
DROP TABLE jbp_r;

SELECT 'an element of the partition key computed from several columns';

-- The smallest and the largest values of the columns in a part are not the values of one row, so the
-- partition of the part cannot be checked.
CREATE TABLE jbp_l (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY (a + b) % 4 ORDER BY tuple();
CREATE TABLE jbp_r (a UInt32, b UInt32) ENGINE = MergeTree PARTITION BY (a + b) % 4 ORDER BY tuple();
INSERT INTO jbp_l SELECT number % 10, intDiv(number, 10) % 10 FROM numbers(100);
INSERT INTO jbp_r SELECT number % 10, intDiv(number, 10) % 10 FROM numbers(100);

SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.a = r.a AND l.b = r.b)
WHERE explain LIKE '%Sharding%'
SETTINGS query_plan_join_shard_by_partitions = 1;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.a = r.a AND l.b = r.b SETTINGS query_plan_join_shard_by_partitions = 0;
SELECT count() FROM jbp_l AS l INNER JOIN jbp_r AS r ON l.a = r.a AND l.b = r.b SETTINGS query_plan_join_shard_by_partitions = 1;

DROP TABLE jbp_l;
DROP TABLE jbp_r;
