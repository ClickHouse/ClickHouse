-- A `LowCardinality` column keeps `-0.0` whether its rows are inserted one by one or as a range.
-- `1 / x` is `-inf` for `-0.0` and `inf` for `0.0`.

SET allow_suspicious_low_cardinality_types = 1;

SELECT 1 / toLowCardinality(-0.0), 1 / toLowCardinality(0.0);
SELECT arrayMap(x -> 1 / x, CAST([-0.0, 1.5, 0.0, -0.0] AS Array(LowCardinality(Float64))));
SELECT arrayMap(x -> 1 / x, CAST([-0.0, 1.5, 0.0, -0.0] AS Array(LowCardinality(Nullable(Float64)))));

DROP TABLE IF EXISTS t_lc_negative_zero_float;
DROP TABLE IF EXISTS t_lc_negative_zero_lc;
DROP TABLE IF EXISTS t_lc_negative_zero_src;
DROP TABLE IF EXISTS t_lc_negative_zero_dst;

CREATE TABLE t_lc_negative_zero_float (id UInt8, k Float64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_lc_negative_zero_float VALUES (1, -0.0), (2, 0.0), (3, -0.0);
CREATE TABLE t_lc_negative_zero_lc (id UInt8, k LowCardinality(Float64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_lc_negative_zero_lc SELECT id, k FROM t_lc_negative_zero_float;
SELECT id, 1 / k FROM t_lc_negative_zero_lc ORDER BY id;
SELECT uniqExact(k) FROM t_lc_negative_zero_lc;

DROP TABLE t_lc_negative_zero_float;
DROP TABLE t_lc_negative_zero_lc;

CREATE TABLE t_lc_negative_zero_src ENGINE = Memory AS
SELECT * FROM format(Values, 'm Map(UInt8, JSON(z LowCardinality(Float64)))', '({1:\'{"z":-0.0}\', 2:\'{"z":0.0}\', 3:\'{"z":-0.0}\'})');

SELECT arrayMap(v -> 1 / getSubcolumn(v, 'z'), mapValues(m)) FROM t_lc_negative_zero_src;
SELECT arrayMap(v -> 1 / getSubcolumn(v, 'z'), arraySlice(mapValues(m), 1, 3)) FROM t_lc_negative_zero_src;
SELECT arrayMap(v -> 1 / getSubcolumn(v, 'z'), arrayConcat(mapValues(m), mapValues(m))) FROM t_lc_negative_zero_src;

CREATE TABLE t_lc_negative_zero_dst (m Map(UInt8, JSON(z LowCardinality(Float64)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lc_negative_zero_dst SELECT m FROM t_lc_negative_zero_src;
SELECT arrayMap(v -> 1 / getSubcolumn(v, 'z'), mapValues(m)) FROM t_lc_negative_zero_dst;

DROP TABLE t_lc_negative_zero_src;
DROP TABLE t_lc_negative_zero_dst;
