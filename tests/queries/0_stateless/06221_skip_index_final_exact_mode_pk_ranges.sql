-- `use_skip_indexes_if_final_exact_mode` (setting description in src/Core/Settings.cpp):
-- "ensure that correct results are returned by scanning newer parts that have overlap with the
-- ranges returned by the skip index". In both cases below the newer part holds a row version that
-- the minmax index rejects, so the documented result is the one FINAL returns with no skip index
-- at all, which every case asserts side by side with the skip index result.

SET use_skip_indexes = 1;
SET use_skip_indexes_if_final = 1;
SET use_skip_indexes_if_final_exact_mode = 1;
-- The coarse search decides how the primary key ranges of the gap case below are cut.
SET merge_tree_coarse_index_granularity = 8;

DROP TABLE IF EXISTS t_final_no_final_mark;
DROP TABLE IF EXISTS t_final_pk_gap;

-- `index_granularity_bytes = 0` turns off adaptive granularity, so the parts carry no final mark
-- and the expansion has no upper key bound to search with. It then falls back to the ranges that
-- the primary key selected, i.e. it reads what FINAL reads without skip indexes.
-- Non-adaptive granularity can only be stored in Wide parts, so the two thresholds that would
-- choose a Compact part are set to zero as well: otherwise the table warns that it ignores them.
CREATE TABLE t_final_no_final_mark (k UInt64, v UInt8, INDEX idx_v v TYPE minmax GRANULARITY 1)
ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS index_granularity = 1, index_granularity_bytes = 0,
         min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_final_no_final_mark;

INSERT INTO t_final_no_final_mark VALUES (1, 1), (2, 1);
-- A newer version of k = 1 that the index rejects for `v = 1`; k = 1 must not be returned.
INSERT INTO t_final_no_final_mark VALUES (1, 0);

SELECT 'no final mark', k FROM t_final_no_final_mark FINAL WHERE v = 1 ORDER BY k;
SELECT 'no final mark, no skip index', k FROM t_final_no_final_mark FINAL WHERE v = 1 ORDER BY k
SETTINGS use_skip_indexes = 0;

-- One row per granule. `k IN (0, 40)` leaves the granules [10, 20] and [20, 30] of the newer part
-- out of the ranges the primary key selects, so those ranges are [0, 1) and [3, 5). The index
-- rejects all of them (`v = 0`); the older part contributes the single key interval [0, 25], whose
-- granules are the marks [0, 3), and the expansion intersects the two: the first primary key range
-- overlaps the interval, the second one lies past its end.
CREATE TABLE t_final_pk_gap (k UInt64, v UInt8, INDEX idx_v v TYPE minmax GRANULARITY 1)
ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS index_granularity = 1;

SYSTEM STOP MERGES t_final_pk_gap;

INSERT INTO t_final_pk_gap VALUES (0, 1), (25, 1);
-- Newer versions of every key, all rejected by the index for `v = 1`; k = 0 must not be counted.
INSERT INTO t_final_pk_gap VALUES (0, 0), (10, 0), (20, 0), (30, 0), (40, 0);

SELECT 'primary key gap', count() FROM t_final_pk_gap FINAL WHERE v = 1 AND k IN (0, 40);
SELECT 'primary key gap, no skip index', count() FROM t_final_pk_gap FINAL WHERE v = 1 AND k IN (0, 40)
SETTINGS use_skip_indexes = 0;

-- Without the `k` condition the primary key selects one range per part, so the expansion adds the
-- marks [0, 3) of the newer part as a whole: only k = 25 survives FINAL with `v = 1`.
SELECT 'one primary key range', count() FROM t_final_pk_gap FINAL WHERE v = 1;
SELECT 'one primary key range, no skip index', count() FROM t_final_pk_gap FINAL WHERE v = 1
SETTINGS use_skip_indexes = 0;

DROP TABLE t_final_no_final_mark;
DROP TABLE t_final_pk_gap;
