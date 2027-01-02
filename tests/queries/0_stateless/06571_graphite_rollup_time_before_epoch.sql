-- The bucket that contains the epoch can start before it in the local time zone: its time must not wrap around

DROP TABLE IF EXISTS t_graphite_epoch_amsterdam;
DROP TABLE IF EXISTS t_graphite_epoch_new_york;

CREATE TABLE t_graphite_epoch_amsterdam (Path String, Time DateTime('Europe/Amsterdam'), Value Float64, Version UInt32)
ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time);
CREATE TABLE t_graphite_epoch_new_york (Path String, Time DateTime('America/New_York'), Value Float64, Version UInt32)
ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time);

INSERT INTO t_graphite_epoch_amsterdam SELECT 'sum_1', number * 60, 1, 1 FROM numbers(240);
INSERT INTO t_graphite_epoch_new_york SELECT 'sum_1', number * 60, 1, 1 FROM numbers(240);

SELECT 'amsterdam final', toUnixTimestamp(Time), Value FROM t_graphite_epoch_amsterdam FINAL ORDER BY Time;
SELECT 'new york final', toUnixTimestamp(Time), Value FROM t_graphite_epoch_new_york FINAL ORDER BY Time;

OPTIMIZE TABLE t_graphite_epoch_amsterdam FINAL;
OPTIMIZE TABLE t_graphite_epoch_new_york FINAL;

SELECT 'amsterdam merged', toUnixTimestamp(Time), Value FROM t_graphite_epoch_amsterdam ORDER BY Time;
SELECT 'new york merged', toUnixTimestamp(Time), Value FROM t_graphite_epoch_new_york ORDER BY Time;

DROP TABLE t_graphite_epoch_amsterdam;
DROP TABLE t_graphite_epoch_new_york;
