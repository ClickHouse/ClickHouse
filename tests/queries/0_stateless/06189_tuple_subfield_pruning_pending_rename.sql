-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: uses the server-global failpoint mt_select_parts_to_mutate_no_free_threads

-- A merge during a pending `RENAME COLUMN` of a named `Tuple` must not treat the subfields of the
-- rename target as pruned in every source part: the source parts still store them under the old name.

DROP TABLE IF EXISTS t_tsp_rename;

CREATE TABLE t_tsp_rename (id UInt64, x Tuple(a UInt64, b UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_tsp_rename VALUES (1, (10, 20));
INSERT INTO t_tsp_rename VALUES (2, (30, 40));

SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
ALTER TABLE t_tsp_rename RENAME COLUMN x TO y SETTINGS alter_sync = 0;
SELECT 'before', id, y FROM t_tsp_rename ORDER BY id;
OPTIMIZE TABLE t_tsp_rename FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'after', id, y FROM t_tsp_rename ORDER BY id;
SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;

DROP TABLE t_tsp_rename;
