-- Index analysis names the nodes of the key DAG in the same way as the predicate nodes,
-- so a key subexpression with a typed constant matches the same predicate.

DROP TABLE IF EXISTS t_typed;
CREATE TABLE t_typed (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, toUInt128(1)) SETTINGS index_granularity = 1;
INSERT INTO t_typed SELECT number FROM numbers(1000);
SELECT 'UInt128 constant', count() FROM t_typed
WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(5), toUInt128(1)) SETTINGS force_primary_key = 1;
-- Another type with the same spelling gives another value.
SELECT 'String constant', count() FROM t_typed
WHERE cityHash64(x, '1') = cityHash64(toUInt64(5), '1') SETTINGS force_primary_key = 0;
DROP TABLE t_typed;

DROP TABLE IF EXISTS t_float;
CREATE TABLE t_float (x UInt64) ENGINE = MergeTree ORDER BY intHash64(toUInt64(x * toFloat32(1.5))) SETTINGS index_granularity = 1;
INSERT INTO t_float SELECT number FROM numbers(1000);
SELECT 'Float32 constant', count() FROM t_float
WHERE intHash64(toUInt64(x * toFloat32(1.5))) = intHash64(toUInt64(15)) SETTINGS force_primary_key = 1;
DROP TABLE t_float;

-- A subexpression of the key: the key column is computed from it.
DROP TABLE IF EXISTS t_subexpr;
CREATE TABLE t_subexpr (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x + toUInt128(1)) SETTINGS index_granularity = 1;
INSERT INTO t_subexpr SELECT number FROM numbers(1000);
SELECT 'subexpression with UInt128 constant', count() FROM t_subexpr
WHERE x + toUInt128(1) = 6 SETTINGS force_primary_key = 1;
SELECT 'subexpression with UInt8 constant', count() FROM t_subexpr
WHERE x + 1 = 6;
DROP TABLE t_subexpr;
