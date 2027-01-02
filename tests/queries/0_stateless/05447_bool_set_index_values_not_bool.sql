-- Index analysis must not read a set element other than 0 or 1 as a `Bool` key value.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_nb_part;
DROP TABLE IF EXISTS t_lcnb_part;
DROP TABLE IF EXISTS t_nb_skip;
DROP TABLE IF EXISTS t_saf_skip;
DROP TABLE IF EXISTS t_bool_key;
DROP TABLE IF EXISTS t_bool_tostring;
DROP TABLE IF EXISTS t_bool_bytes;

-- One part per value, so each part's key range is a single point.
CREATE TABLE t_nb_part (b Nullable(Bool)) ENGINE = MergeTree PARTITION BY b ORDER BY b SETTINGS allow_nullable_key = 1;
INSERT INTO t_nb_part VALUES (true);
INSERT INTO t_nb_part VALUES (false);

CREATE TABLE t_lcnb_part (b LowCardinality(Nullable(Bool))) ENGINE = MergeTree PARTITION BY b ORDER BY b SETTINGS allow_nullable_key = 1;
INSERT INTO t_lcnb_part VALUES (true);
INSERT INTO t_lcnb_part VALUES (false);

CREATE TABLE t_nb_skip (k UInt8, b Nullable(Bool), INDEX ib b TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_nb_skip VALUES (1, true), (2, false);

CREATE TABLE t_saf_skip (k UInt8, b SimpleAggregateFunction(anyLast, Bool), a Array(SimpleAggregateFunction(anyLast, Bool)),
    INDEX ib b TYPE minmax GRANULARITY 1, INDEX ia a TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_saf_skip VALUES (1, true, [true]), (2, false, [false]);

CREATE TABLE t_bool_key (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1;
INSERT INTO t_bool_key VALUES (true);
INSERT INTO t_bool_key VALUES (false);

CREATE TABLE t_bool_tostring (b Bool) ENGINE = MergeTree ORDER BY toString(b);
INSERT INTO t_bool_tostring VALUES (true);
INSERT INTO t_bool_tostring VALUES (false);

-- A `Bool` key can hold other bytes, which a `UInt8` set element still matches.
CREATE TABLE t_bool_bytes (x Bool, INDEX ix x TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 16;
INSERT INTO t_bool_bytes SELECT reinterpret(toUInt8(intDiv(number, 16)), 'Bool') FROM numbers(64);

SELECT 'nb literal', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (10) ORDER BY b);
SELECT 'nb global', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b GLOBAL NOT IN (NULL, 1024, 10) ORDER BY b);
SELECT 'nb 0,10', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (0, 10) ORDER BY b);
SELECT 'nb array', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN [255] ORDER BY b);
SELECT 'nb subquery', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (SELECT 10) ORDER BY b);
SELECT 'nb has', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE NOT has([10], b) ORDER BY b) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT 'nb in', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b IN (1, 10) ORDER BY b);
SELECT 'nb wide', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (toUInt128(2)) ORDER BY b);
SELECT 'nb wide signed', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (toInt256(2)) ORDER BY b);
SELECT 'nb float', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (2.) ORDER BY b);
SELECT 'nb float in', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b IN (1., 2.) ORDER BY b);
SELECT 'nb tlp', count() FROM (
    SELECT DISTINCT b FROM t_nb_part WHERE b GLOBAL IN (NULL, 1024, 10)
    UNION DISTINCT SELECT DISTINCT b FROM t_nb_part WHERE NOT (b GLOBAL IN (NULL, 1024, 10))
    UNION DISTINCT SELECT DISTINCT b FROM t_nb_part WHERE isNull(b GLOBAL IN (NULL, 1024, 10)));
SELECT 'lcnb literal', groupArray(b) FROM (SELECT b FROM t_lcnb_part WHERE b NOT IN (10) ORDER BY b);
SELECT 'skip literal', groupArray(b) FROM (SELECT b FROM t_nb_skip WHERE b NOT IN (10) ORDER BY b);
SELECT 'skip subquery', groupArray(b) FROM (SELECT b FROM t_nb_skip WHERE b NOT IN (SELECT 10) ORDER BY b);
SELECT 'saf has', groupArray(b) FROM (SELECT b FROM t_saf_skip WHERE NOT has(CAST([2], 'Array(LowCardinality(UInt8))'), b) ORDER BY b) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT 'saf array has', groupArray(a) FROM (SELECT a FROM t_saf_skip WHERE NOT has(CAST([[2]], 'Array(Array(LowCardinality(UInt8)))'), a) ORDER BY a) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT 'tonullable literal', groupArray(b) FROM (SELECT b FROM t_bool_key WHERE toNullable(b) NOT IN (2) ORDER BY b);
-- A `Bool` set element can hold another byte too.
SELECT 'tonullable bool', groupArray(b) FROM (SELECT b FROM t_bool_key WHERE toNullable(b) NOT IN (SELECT x FROM t_bool_bytes WHERE x = reinterpret(toUInt8(2), 'Bool')) ORDER BY b);
SELECT 'nb bool', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE b NOT IN (SELECT reinterpret(toUInt8(2), 'Bool')) ORDER BY b);
SELECT 'tonullable bool in', count() FROM t_bool_key WHERE toNullable(b) IN (SELECT reinterpret(toUInt8(2), 'Bool'));
SELECT 'nb bool has', groupArray(b) FROM (SELECT b FROM t_nb_part WHERE NOT has([reinterpret(toUInt8(2), 'Bool')], b) ORDER BY b) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT 'tostring literal', groupArray(b) FROM (SELECT b FROM t_bool_tostring WHERE b NOT IN (2) ORDER BY b);
SELECT 'bytes subquery', count() FROM t_bool_bytes WHERE x IN (SELECT toUInt8(2));
SELECT 'bytes has', count() FROM t_bool_bytes WHERE has([toUInt8(2)], x);
SELECT 'bytes set index', count() FROM t_bool_bytes WHERE x IN (SELECT toUInt8(2))
SETTINGS use_primary_key = 0, secondary_indices_enable_bulk_filtering = 0;

DROP TABLE t_nb_part;
DROP TABLE t_lcnb_part;
DROP TABLE t_nb_skip;
DROP TABLE t_saf_skip;
DROP TABLE t_bool_key;
DROP TABLE t_bool_tostring;
DROP TABLE t_bool_bytes;
