-- A column TTL resets the expired values to the default of the column. A merge reads on behalf of no user,
-- so a default that reads a table (`x IN table`) must not read it with the full access of the storage.

DROP TABLE IF EXISTS t_ttl_in_table;
DROP TABLE IF EXISTS keys_ttl_in_table;

CREATE TABLE keys_ttl_in_table (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO keys_ttl_in_table VALUES (42);

CREATE TABLE t_ttl_in_table (p UInt64, d DateTime, f UInt8 DEFAULT p IN keys_ttl_in_table TTL d + INTERVAL 1 DAY)
ENGINE = MergeTree ORDER BY p;

-- The insert evaluates the default on behalf of the inserting user.
INSERT INTO t_ttl_in_table (p, d) VALUES (42, '2000-01-01 00:00:00'), (1, '2000-01-01 00:00:00');
SELECT p, f FROM t_ttl_in_table ORDER BY p;

-- The merge applying the TTL would have to evaluate the default again.
OPTIMIZE TABLE t_ttl_in_table FINAL; -- { serverError ACCESS_DENIED }
SELECT p, f FROM t_ttl_in_table ORDER BY p;

DROP TABLE t_ttl_in_table;
DROP TABLE keys_ttl_in_table;
