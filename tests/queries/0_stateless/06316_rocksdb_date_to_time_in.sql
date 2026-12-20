-- Tags: no-fasttest, use-rocksdb
-- Tag no-fasttest: EmbeddedRocksDB is disabled in fast test.

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS rocksdb_time_lookup;
CREATE TABLE rocksdb_time_lookup (t Time, t64 Time64(3)) ENGINE = EmbeddedRocksDB PRIMARY KEY (t, t64);
INSERT INTO rocksdb_time_lookup SELECT CAST('24:00:00' AS Time), CAST('48:00:00' AS Time64(3));

-- The lookup must find the same key as a scan, which converts the stored times to dates.
SELECT * FROM rocksdb_time_lookup WHERE (t, t64) IN (SELECT toDate('1970-01-02'), toDate32('1970-01-03'));
SELECT * FROM rocksdb_time_lookup WHERE (materialize(t), t64) IN (SELECT toDate('1970-01-02'), toDate32('1970-01-03'));
SELECT * FROM rocksdb_time_lookup WHERE (t, t64) IN (SELECT toDate32('1970-01-02'), toDate('1970-01-03'));

DROP TABLE rocksdb_time_lookup;
