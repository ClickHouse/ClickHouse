-- Tags: no-replicated-database
-- no-replicated-database: the batch mixes replicated `DROP INDEX` with non-replicated
-- `MODIFY SETTING`, which a `Replicated` database prohibits (`QUERY_IS_PROHIBITED`).

-- With escaping off, `a b` is stored as `skp_idx_a b` and `a%20b` as `skp_idx_a%20b`. With escaping
-- on, `a b` resolves to `skp_idx_a%20b`: the files of `a%20b`. Dropping `a%20b` in the same `ALTER`
-- that enables escaping does not remove its files yet, so the change is still rejected.
-- The separate-statement cases are in `05843_alter_escape_index_filenames_collision`.

DROP TABLE IF EXISTS t_policy_collision_same_batch;

CREATE TABLE t_policy_collision_same_batch
(
    k UInt64,
    v UInt64,
    w UInt64,
    INDEX `a%20b` v TYPE minmax GRANULARITY 1,
    INDEX `a b` w TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS escape_index_filenames = 0, index_granularity = 8,
         min_bytes_for_wide_part = 0, packed_skip_index_max_bytes = 0,
         add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_policy_collision_same_batch SELECT number, 0, 1 FROM numbers(100)
SETTINGS materialize_skip_indexes_on_insert = 1;

ALTER TABLE t_policy_collision_same_batch DROP INDEX `a%20b`, MODIFY SETTING escape_index_filenames = 1; -- { serverError BAD_ARGUMENTS }

SELECT count() FROM t_policy_collision_same_batch WHERE w = 1 SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_policy_collision_same_batch WHERE w = 1 SETTINGS use_skip_indexes = 0;

DROP TABLE t_policy_collision_same_batch;
