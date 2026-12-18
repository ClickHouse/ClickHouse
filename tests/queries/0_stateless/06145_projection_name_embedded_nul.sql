-- A projection name is used unescaped as a directory name inside a part. The local disk truncates paths at the
-- first NUL byte, so a projection named `..\0` addressed the table's data directory and an INSERT deleted its parts.

DROP TABLE IF EXISTS t_projection_name_nul;

CREATE TABLE t_projection_name_nul (x UInt64, PROJECTION `..\0` (SELECT x ORDER BY x)) ENGINE = MergeTree ORDER BY x; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_projection_name_nul (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_projection_name_nul SELECT number FROM numbers(1000);

ALTER TABLE t_projection_name_nul ADD PROJECTION `..\0` (SELECT x ORDER BY x); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_projection_name_nul ADD PROJECTION `p\0` (SELECT x ORDER BY x); -- { serverError BAD_ARGUMENTS }

INSERT INTO t_projection_name_nul VALUES (1000);
SELECT count(), sum(x) FROM t_projection_name_nul;
SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_name_nul';

DROP TABLE t_projection_name_nul;
