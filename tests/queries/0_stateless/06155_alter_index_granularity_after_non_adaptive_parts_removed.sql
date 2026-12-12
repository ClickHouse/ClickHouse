-- Tags: no-replicated-database
-- no-replicated-database: granularity changes are refused in a Replicated database, covered by 05877

-- The granularity becomes alterable once the non-adaptive parts are gone, also in a table that loaded such parts.

DROP TABLE IF EXISTS t_granularity_fixed_src;
DROP TABLE IF EXISTS t_granularity_after_removed;

CREATE TABLE t_granularity_fixed_src (a UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_granularity_after_removed (a UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;

INSERT INTO t_granularity_fixed_src SELECT number FROM numbers(20000);
ALTER TABLE t_granularity_after_removed ATTACH PARTITION ID 'all' FROM t_granularity_fixed_src;

-- The reload loads the non-adaptive part.
DETACH TABLE t_granularity_after_removed;
ATTACH TABLE t_granularity_after_removed;
ALTER TABLE t_granularity_after_removed MODIFY SETTING index_granularity = 1024; -- { serverError READONLY_SETTING }

TRUNCATE TABLE t_granularity_after_removed SETTINGS truncate_removes_parts_immediately = 1;
ALTER TABLE t_granularity_after_removed MODIFY SETTING index_granularity = 1024;

-- New parts are written with the new granularity.
INSERT INTO t_granularity_after_removed SELECT number FROM numbers(20000);
SELECT count(), sum(a) FROM t_granularity_after_removed;
SELECT min(marks >= intDiv(rows + 1023, 1024)) FROM system.parts
WHERE database = currentDatabase() AND table = 't_granularity_after_removed' AND active AND rows > 0;

DROP TABLE t_granularity_after_removed;
DROP TABLE t_granularity_fixed_src;
