-- A partition key `x % N` is stored as `moduloLegacy`, which has another result type than `modulo` for a signed `x`.
-- The predicate `x % N` must still prune the partitions when the key is matched by structure.

SET analyze_index_match_key_by_structure = 1;

DROP TABLE IF EXISTS t_signed_modulo_partition;
CREATE TABLE t_signed_modulo_partition (id Int64) ENGINE = MergeTree PARTITION BY id % 16 ORDER BY id;
INSERT INTO t_signed_modulo_partition SELECT toInt64(number) - 80 FROM numbers(160);

SELECT sum(id) FROM t_signed_modulo_partition WHERE id % 16 = 3 SETTINGS max_partitions_to_read = 1;
SELECT sum(id) FROM t_signed_modulo_partition WHERE id % 16 = -3 SETTINGS max_partitions_to_read = 1;
SELECT sum(id) FROM t_signed_modulo_partition WHERE id % 16 IN (3, 5) SETTINGS max_partitions_to_read = 2;
SELECT sum(id) FROM t_signed_modulo_partition WHERE id % 16 != 3;

DROP TABLE t_signed_modulo_partition;

-- A remainder of 200 does not fit in the `Int8` of `moduloLegacy`: 150 is stored in the partition -106.
DROP TABLE IF EXISTS t_signed_modulo_partition_wide;
CREATE TABLE t_signed_modulo_partition_wide (id Int32) ENGINE = MergeTree PARTITION BY id % 200 ORDER BY id;
INSERT INTO t_signed_modulo_partition_wide VALUES (3), (203), (-197), (50), (150), (350), (-106), (-306);

SELECT sum(id) FROM t_signed_modulo_partition_wide WHERE id % 200 = 3;
SELECT sum(id) FROM t_signed_modulo_partition_wide WHERE id % 200 = 150;
SELECT sum(id) FROM t_signed_modulo_partition_wide WHERE id % 200 = -106;
SELECT sum(id) FROM t_signed_modulo_partition_wide WHERE id % 200 != -106;
SELECT sum(id) FROM t_signed_modulo_partition_wide WHERE id % 200 NOT IN (-106);

DROP TABLE t_signed_modulo_partition_wide;

-- A tuple partition key.
DROP TABLE IF EXISTS t_signed_modulo_partition_tuple;
CREATE TABLE t_signed_modulo_partition_tuple (d Date, id Int32) ENGINE = MergeTree PARTITION BY (toYYYYMM(d), id % 8) ORDER BY id;
INSERT INTO t_signed_modulo_partition_tuple SELECT toDate('2026-01-01') + number % 2 * 40, toInt32(number) - 40 FROM numbers(80);

SELECT sum(id) FROM t_signed_modulo_partition_tuple WHERE id % 8 = 2 AND toYYYYMM(d) = 202601 SETTINGS max_partitions_to_read = 1;

DROP TABLE t_signed_modulo_partition_tuple;
