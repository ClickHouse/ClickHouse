-- Tags: no-distributed-interpreters, no-parallel-replicas, no-replicated-database, no-random-settings, no-random-merge-tree-settings, no-shared-merge-tree
-- no-shared-merge-tree: in private CI jobs (meta storage in keeper) the merged part of t_nullif_skip_index
-- deterministically gets 244 granules instead of 245, changing the EXPLAIN indexes output.

-- The reference is recorded in the legacy EXPLAIN format; keep it independent of the pretty default.
SET explain_query_plan_default = 'legacy';
SET optimize_skip_always_true_conditions = 0; -- the condition is true in all selected parts, so it would move to PREWHERE

DROP TABLE IF EXISTS t_nullif_pruning;

CREATE TABLE t_nullif_pruning (team UInt64, k UInt8) 
ENGINE = MergeTree 
ORDER BY (team, k) 
SETTINGS index_granularity = 8192, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_nullif_pruning SELECT 1, number % 200 FROM numbers(2000000);
OPTIMIZE TABLE t_nullif_pruning FINAL;

-- This should successfully prune granules (2/245) instead of a full scan
EXPLAIN indexes = 1 SELECT count() FROM t_nullif_pruning WHERE team = 1 AND nullIf(k, 255) = 5;

SELECT '--- NEGATIVE TESTS (Should fallback to full scan) ---';
EXPLAIN indexes = 1 SELECT count() FROM t_nullif_pruning WHERE team = 1 AND nullIf(k, 255) != 5;
EXPLAIN indexes = 1 SELECT count() FROM t_nullif_pruning WHERE team = 1 AND nullIf(k, k) = 5;
EXPLAIN indexes = 1 SELECT count() FROM t_nullif_pruning WHERE team = 1 AND nullIf(k, toInt16(5)) = 5;

DROP TABLE t_nullif_pruning;

-- Regression test for FixedString zero-padding type matching
DROP TABLE IF EXISTS t_nullif_fixedstring;
CREATE TABLE t_nullif_fixedstring (s FixedString(5)) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_nullif_fixedstring VALUES ('abc\0\0');

EXPLAIN indexes = 1 SELECT count() FROM t_nullif_fixedstring WHERE nullIf(s, 'abc') = 'abc\0';
SELECT count() FROM t_nullif_fixedstring WHERE nullIf(s, 'abc') = 'abc\0';

DROP TABLE IF EXISTS t_nullif_fixedstring;

-- Regression test for Partition Pruning
DROP TABLE IF EXISTS t_nullif_partition;
CREATE TABLE t_nullif_partition (p UInt8, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY v SETTINGS index_granularity = 8192, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nullif_partition SELECT number % 10, number FROM numbers(2000000);
OPTIMIZE TABLE t_nullif_partition FINAL;

EXPLAIN indexes = 1 SELECT count() FROM t_nullif_partition WHERE nullIf(p, 255) = 5 SETTINGS optimize_use_implicit_projections = 0;
DROP TABLE t_nullif_partition;

-- Regression test for MinMax Skip Index Pruning
DROP TABLE IF EXISTS t_nullif_skip_index;
CREATE TABLE t_nullif_skip_index (id UInt64, s UInt8, INDEX idx_s s TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192, add_minmax_index_for_numeric_columns = 0;
-- Shape data monotonically so each granule contains a distinct narrow minmax range
INSERT INTO t_nullif_skip_index SELECT number, toUInt8(number / 8192) FROM numbers(2000000);
OPTIMIZE TABLE t_nullif_skip_index FINAL;

EXPLAIN indexes = 1 SELECT count() FROM t_nullif_skip_index WHERE nullIf(s, 255) = 50;
DROP TABLE IF EXISTS t_nullif_skip_index;

-- Regression test: nullIf(b, sentinel) = const with skip index must produce non-trivial condition
-- and prune granules. This fails if tryRewriteNullIfComparison is removed.
DROP TABLE IF EXISTS t_nullif_coalesce;
CREATE TABLE t_nullif_coalesce (a Nullable(UInt8), b UInt8, INDEX idx_b b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 3, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nullif_coalesce VALUES (NULL,1),(NULL,2),(NULL,3),(NULL,5),(NULL,6),(NULL,7),(NULL,250),(NULL,251),(NULL,252);
SET use_skip_indexes_for_disjunctions = 1;
-- nullIf(b, 255) = 5 must prune via idx_b (non-trivial condition, reduced granules)
EXPLAIN indexes = 1 SELECT count() FROM t_nullif_coalesce WHERE nullIf(b, 255) = 5;
SELECT count() FROM t_nullif_coalesce WHERE nullIf(b, 255) = 5;
-- nullIf(coalesce(a, b), 255) = 5 correctness: result must be 1 even with skip indexes enabled
SELECT count() FROM t_nullif_coalesce WHERE nullIf(coalesce(a, b), 255) = 5;
DROP TABLE t_nullif_coalesce;
