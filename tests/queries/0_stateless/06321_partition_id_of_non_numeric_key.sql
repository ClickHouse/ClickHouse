-- The identifier of a partition whose key is not a number is the hash of the key, written as hexadecimal digits.
-- It is a part of the names of the data parts, so it has to be the same on every platform.
-- On s390x it was a string of zeros, whatever the key.

SELECT partitionId('a'), partitionId('b'), partitionId(1.5), partitionId(1, 'x'), partitionId(toUUID('00010203-0405-0607-0809-0a0b0c0d0e0f'));

DROP TABLE IF EXISTS t_partition_by_string;
CREATE TABLE t_partition_by_string (s String, x UInt64) ENGINE = MergeTree PARTITION BY s ORDER BY x;

INSERT INTO t_partition_by_string VALUES ('a', 1);
INSERT INTO t_partition_by_string VALUES ('b', 2);

SELECT partition_id, name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_partition_by_string' AND active ORDER BY name;
SELECT s, x FROM t_partition_by_string ORDER BY x;

DROP TABLE t_partition_by_string;
