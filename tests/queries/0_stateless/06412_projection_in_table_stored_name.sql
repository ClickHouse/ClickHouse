-- A table on the right of `IN` in a projection key or aggregate is named `db.table` in the projection columns.

DROP TABLE IF EXISTS t_in;
DROP TABLE IF EXISTS t_in_src;
DROP TABLE IF EXISTS t_in_set;

CREATE TABLE t_in_src (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE t_in_set (s String) ENGINE = Set;
INSERT INTO t_in_src VALUES ('1');
INSERT INTO t_in_set VALUES ('2');

CREATE TABLE t_in (a UInt32) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_in ADD PROJECTION p_key (SELECT count() GROUP BY toString(a) IN t_in_src);
ALTER TABLE t_in ADD PROJECTION p_agg (SELECT a, countIf(toString(a) GLOBAL NOT IN t_in_src) GROUP BY a);
ALTER TABLE t_in ADD PROJECTION p_set (SELECT count() GROUP BY toString(a) IN t_in_set);

INSERT INTO t_in VALUES (1), (2), (3);
-- The projections are built again from their stored definitions, as after a restart.
DETACH TABLE t_in;
ATTACH TABLE t_in;
INSERT INTO t_in VALUES (1);
OPTIMIZE TABLE t_in FINAL;

SELECT 'stored names';
SELECT DISTINCT name, replace(column, currentDatabase(), 'db')
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_in' AND active
ORDER BY ALL;

SELECT 'p_key';
SELECT COLUMNS('^in\\('), COLUMNS('^count') APPLY finalizeAggregation
FROM mergeTreeProjection(currentDatabase(), t_in, p_key) ORDER BY ALL;

SELECT 'p_agg';
SELECT a, COLUMNS('^countIf') APPLY finalizeAggregation
FROM mergeTreeProjection(currentDatabase(), t_in, p_agg) ORDER BY ALL;

SELECT 'p_set';
SELECT COLUMNS('^in\\('), COLUMNS('^count') APPLY finalizeAggregation
FROM mergeTreeProjection(currentDatabase(), t_in, p_set) ORDER BY ALL;

SELECT 'queries';
SELECT toString(a) IN t_in_src AS k, count() FROM t_in GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1;
SELECT toString(a) IN t_in_src AS k, count() FROM t_in GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
SELECT toString(a) IN t_in_set AS k, count() FROM t_in GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1;
SELECT toString(a) IN t_in_set AS k, count() FROM t_in GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;

SELECT 'hypothetical projection';
CREATE HYPOTHETICAL PROJECTION hp ON t_in (SELECT 1 GROUP BY a, toString(a) GLOBAL NOT IN t_in_src);
SELECT name, type FROM system.hypothetical_projections WHERE database = currentDatabase() AND table = 't_in';
DROP HYPOTHETICAL PROJECTION hp ON t_in;

DROP TABLE t_in;
DROP TABLE t_in_set;
DROP TABLE t_in_src;
