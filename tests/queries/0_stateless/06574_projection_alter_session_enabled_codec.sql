-- `ADD PROJECTION` checks the aggregates of the projection against the settings of the issuing session, not the global ones.

DROP TABLE IF EXISTS t_projection_wallaby;
CREATE TABLE t_projection_wallaby (x Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_projection_wallaby SELECT number FROM numbers(1000);

SET enable_wallaby_codec = 0;
ALTER TABLE t_projection_wallaby ADD PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x)); -- { serverError BAD_ARGUMENTS }

SET enable_wallaby_codec = 1;
ALTER TABLE t_projection_wallaby ADD PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x));
ALTER TABLE t_projection_wallaby MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT name FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_wallaby';

-- The stored definition stays loadable when the codec is disabled.
SET enable_wallaby_codec = 0;
DETACH TABLE t_projection_wallaby;
ATTACH TABLE t_projection_wallaby;
SELECT count() FROM t_projection_wallaby;

DROP TABLE t_projection_wallaby;
