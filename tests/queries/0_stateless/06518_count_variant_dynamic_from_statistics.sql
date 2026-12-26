-- `count` of a `Variant` or `Dynamic` column answered from statistics must not count its NULLs.

SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;

DROP TABLE IF EXISTS t_count_variant;
DROP TABLE IF EXISTS t_count_dynamic;

CREATE TABLE t_count_variant (k UInt64, v Variant(Int64, String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_count_variant VALUES (0, NULL), (0, 2), (1, 'c');

SELECT count(v) FROM t_count_variant;
SELECT count(v) FROM t_count_variant SETTINGS optimize_use_implicit_projections = 0;

CREATE TABLE t_count_dynamic (k UInt64, v Dynamic) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_count_dynamic VALUES (0, NULL), (0, 2), (1, 'c');

SELECT count(v) FROM t_count_dynamic;
SELECT count(v) FROM t_count_dynamic SETTINGS optimize_use_implicit_projections = 0;

DROP TABLE t_count_variant;
DROP TABLE t_count_dynamic;
