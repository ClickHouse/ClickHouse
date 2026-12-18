-- A change of `escape_index_filenames` must not hand the files of a dropped skip index to another
-- index. `KILL MUTATION` removes a `DROP INDEX` mutation but not the files of the index, so the
-- parts themselves are checked, not the list of unfinished mutations.

DROP TABLE IF EXISTS t_policy_collision_killed;

-- With escaping on, `a/b` is stored as `skp_idx_a%2Fb` and `a%2Fb` as `skp_idx_a%252Fb`.
-- With escaping off, `a%2Fb` resolves to `skp_idx_a%2Fb`: the files of `a/b`.
CREATE TABLE t_policy_collision_killed
(
    k UInt64,
    v UInt64,
    w UInt64,
    INDEX `a/b` v TYPE minmax GRANULARITY 1,
    INDEX `a%2Fb` w TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS escape_index_filenames = 1, index_granularity = 8,
         min_bytes_for_wide_part = 0, packed_skip_index_max_bytes = 0,
         add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_policy_collision_killed SELECT number, 0, 1 FROM numbers(100)
SETTINGS materialize_skip_indexes_on_insert = 1;

-- Drop `a/b` and cancel its mutation: the index is gone from the metadata, no mutation is left,
-- and the part still owns the files.
SYSTEM STOP MERGES t_policy_collision_killed;
ALTER TABLE t_policy_collision_killed DROP INDEX `a/b` SETTINGS alter_sync = 0, mutations_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_policy_collision_killed' FORMAT Null;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_policy_collision_killed' AND NOT is_done;

SELECT 'killed drop';
ALTER TABLE t_policy_collision_killed MODIFY SETTING escape_index_filenames = 0; -- { serverError BAD_ARGUMENTS }

SELECT count() FROM t_policy_collision_killed WHERE w = 1 SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_policy_collision_killed WHERE w = 1 SETTINGS use_skip_indexes = 0;

-- A merge writes only the indices the table has, so the rewritten part no longer owns the files.
SYSTEM START MERGES t_policy_collision_killed;
OPTIMIZE TABLE t_policy_collision_killed FINAL;

SELECT 'rewritten part';
ALTER TABLE t_policy_collision_killed MODIFY SETTING escape_index_filenames = 0;

SELECT count() FROM t_policy_collision_killed WHERE w = 1 SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_policy_collision_killed WHERE w = 1 SETTINGS use_skip_indexes = 0;

DROP TABLE t_policy_collision_killed;

-- Files that can only be the index's own are adopted again: no other index name maps to
-- `skp_idx_idx_ESPAÑA` with escaping on, so switching escaping off again is allowed while the part
-- owns that file, and the index is usable as before.
DROP TABLE IF EXISTS t_policy_readopt;

CREATE TABLE t_policy_readopt
(
    k UInt64,
    v UInt64,
    INDEX `idx_ESPAÑA` v TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS escape_index_filenames = 0, index_granularity = 8,
         min_bytes_for_wide_part = 0, packed_skip_index_max_bytes = 0,
         add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_policy_readopt SELECT number, number FROM numbers(100)
SETTINGS materialize_skip_indexes_on_insert = 1;

SELECT 'adopt own files';
SELECT secondary_indices_materialized FROM system.parts
WHERE database = currentDatabase() AND table = 't_policy_readopt' AND active;

ALTER TABLE t_policy_readopt MODIFY SETTING escape_index_filenames = 1;
SELECT secondary_indices_materialized FROM system.parts
WHERE database = currentDatabase() AND table = 't_policy_readopt' AND active;

ALTER TABLE t_policy_readopt MODIFY SETTING escape_index_filenames = 0;
SELECT secondary_indices_materialized FROM system.parts
WHERE database = currentDatabase() AND table = 't_policy_readopt' AND active;

SELECT count() FROM t_policy_readopt WHERE v = 42 SETTINGS use_skip_indexes = 1;

DROP TABLE t_policy_readopt;
