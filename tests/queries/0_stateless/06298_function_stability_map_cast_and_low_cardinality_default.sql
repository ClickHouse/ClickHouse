-- A `Map` is cast to an array of tuples by position, so the parsing of a `String` into a `DateTime` depends on the settings.
SET allow_unstable_functions_in_keys = 0;
DROP TABLE IF EXISTS t_map;
CREATE TABLE t_map (m Map(UInt32, String)) ENGINE = MergeTree
    ORDER BY CAST(m AS Array(Tuple(values String, keys DateTime('UTC')))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_map (m Map(UInt32, String)) ENGINE = MergeTree
    ORDER BY CAST(m AS Array(Tuple(keys UInt64, values String)));
DROP TABLE t_map;

-- The functions `*OrDefault` with `LowCardinality` arguments are classified by their conversion.
DROP TABLE IF EXISTS t_lc;
CREATE TABLE t_lc (s String, d LowCardinality(String)) ENGINE = MergeTree ORDER BY accurateCastOrDefault(s, 'String', d);
ALTER TABLE t_lc ADD COLUMN n UInt32;
INSERT INTO t_lc (s, d) VALUES ('a', 'b');
SELECT * FROM t_lc;
DROP TABLE t_lc;

SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_lc (s String, d LowCardinality(UInt64)) ENGINE = MergeTree ORDER BY toUInt64OrDefault(s, d);
DROP TABLE t_lc;
CREATE TABLE t_lc (n UInt64) ENGINE = MergeTree ORDER BY accurateCastOrDefault(n, toLowCardinality('UInt32'));
DROP TABLE t_lc;
CREATE TABLE t_lc (s String) ENGINE = MergeTree ORDER BY toDecimal64OrDefault(s, toLowCardinality(toUInt8(3)));
DROP TABLE t_lc;
SELECT 'ok';
