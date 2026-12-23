DROP TABLE IF EXISTS t_parts_cols;

CREATE TABLE t_parts_cols (d Date, k UInt64, v String, PROJECTION p (SELECT v, k ORDER BY v)) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k SETTINGS old_parts_lifetime = 100500;
SYSTEM STOP MERGES t_parts_cols;
INSERT INTO t_parts_cols VALUES ('2026-01-05', 1, 'a');
INSERT INTO t_parts_cols VALUES ('2026-01-06', 2, 'b');
SYSTEM START MERGES t_parts_cols;
OPTIMIZE TABLE t_parts_cols FINAL;

SELECT 'projection_parts_columns partition', partition FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_parts_cols' AND column = 'k' GROUP BY partition;
SELECT 'parts_columns remove_time', remove_time = 0 FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_cols' AND column = 'k' AND active;
SELECT 'parts_columns state', active, _state FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_parts_cols' AND column = 'k' GROUP BY active, _state ORDER BY active, _state;
SELECT 'projection_parts_columns state', active, _state FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_parts_cols' AND column = 'k' GROUP BY active, _state ORDER BY active, _state;
SELECT 'projection_parts_columns remove_time', remove_time = 0 FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_parts_cols' AND column = 'k' AND active;

DROP TABLE t_parts_cols;
