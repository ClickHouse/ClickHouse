-- A column `a.size0` next to an `Array` column `a` that a part does not hold is filled from its default there, also
-- while a `RENAME COLUMN` of it is pending: the old name is not taken for the sizes of `a`. Its default is not
-- deterministic, so a column whose default reads it must not be read lazily.

DROP TABLE IF EXISTS t_lazy_shadowing_rename;

CREATE TABLE t_lazy_shadowing_rename (k UInt64, a Array(UInt64), `a.size0` UInt64 DEFAULT rand64())
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_lazy_shadowing_rename (k, a) SELECT number, [number] FROM numbers(1000);
ALTER TABLE t_lazy_shadowing_rename CLEAR COLUMN `a.size0` SETTINGS mutations_sync = 2;
ALTER TABLE t_lazy_shadowing_rename ADD COLUMN s String DEFAULT toString(`a.size0`);

SYSTEM STOP MERGES t_lazy_shadowing_rename;
ALTER TABLE t_lazy_shadowing_rename RENAME COLUMN `a.size0` TO `a.sz` SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT count(), countIf(n = toUInt64(s))
FROM (SELECT `a.sz` AS n, s FROM t_lazy_shadowing_rename ORDER BY `a.sz` LIMIT 20)
SETTINGS max_threads = 1, optimize_move_to_prewhere = 0,
    query_plan_max_limit_for_lazy_materialization = 1000, query_plan_optimize_lazy_materialization = 1;

DROP TABLE t_lazy_shadowing_rename;
