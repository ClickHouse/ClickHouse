-- Tags: no-fasttest, use-rocksdb

-- An exact key lookup compares a `Time` key with a `DateTime` constant by the raw seconds, like `=` does.
DROP TABLE IF EXISTS t_time_key;
CREATE TABLE t_time_key (k Time, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO t_time_key SELECT CAST(100000 AS Time), 1;
SELECT count() FROM t_time_key WHERE k = toDateTime(100000, 'UTC');
SELECT count() FROM t_time_key WHERE identity(k) = toDateTime(100000, 'UTC');
DROP TABLE t_time_key;
DROP TABLE IF EXISTS t_time_tuple_key;
CREATE TABLE t_time_tuple_key (k Time, k2 UInt8, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY (k, k2);
INSERT INTO t_time_tuple_key SELECT CAST(100000 AS Time), 1, 1;
SELECT count() FROM t_time_tuple_key WHERE (k, k2) = (toDateTime(100000, 'UTC'), 1);
DROP TABLE t_time_tuple_key;
