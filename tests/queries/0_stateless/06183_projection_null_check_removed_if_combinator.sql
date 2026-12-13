-- The analyzer removes the -If combinator from an aggregate function whose condition is a constant true, which
-- `x IS NOT NULL` is for a non-nullable `x`. The query then asks for `count()` and `sum(v)`, while the projection
-- stores the states of `countIf(x IS NOT NULL)` and `sumIf(v, x IS NOT NULL)`. These are the states of `count()` and
-- `sum(v)` in every projection part which records `x` as a non-nullable source of its states.

SET enable_analyzer = 1;
SET optimize_use_projections = 1;
-- The row count has to come from the projection `p`, not from the metadata of the parts.
SET optimize_trivial_count_query = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS projection_null_check_removed_if;
CREATE TABLE projection_null_check_removed_if
(
    id UInt64,
    g UInt8,
    x String,
    v UInt64,
    nv Nullable(UInt64),
    PROJECTION p
    (
        SELECT g, countIf(x IS NULL), countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL),
            countIf(nv, x IS NOT NULL), sumIf(nv, x IS NOT NULL)
        GROUP BY g
    )
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO projection_null_check_removed_if VALUES (1, 0, 'a', 10, 1), (2, 1, 'b', 20, NULL), (3, 1, 'c', 30, 3);

SELECT 'query of the projection';
SELECT g, countIf(x IS NULL), countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
GROUP BY g ORDER BY g
SETTINGS force_optimize_projection_name = 'p';

SELECT 'only the condition which is true';
SELECT countIf(x IS NOT NULL) FROM projection_null_check_removed_if SETTINGS force_optimize_projection_name = 'p';
SELECT sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if SETTINGS force_optimize_projection_name = 'p';

SELECT 'functions without the combinator';
SELECT g, count(), sum(v) FROM projection_null_check_removed_if GROUP BY g ORDER BY g
SETTINGS force_optimize_projection_name = 'p';

-- The read of the only part is the read of the projection.
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
    SETTINGS force_optimize_projection_name = 'p', enable_parallel_replicas = 0);

-- The condition which is false is not the removed one: `countIf(x IS NULL)` is not `count()`.
SELECT 'condition which is false';
SELECT countIf(x IS NULL), count() FROM projection_null_check_removed_if SETTINGS force_optimize_projection_name = 'p';

-- The state of a function with the combinator over a `Nullable` argument is not the state of the function without it:
-- the state of `countIf` has a flag which the state of `count` does not have. The states of the projection are not
-- read as the states of such a function.
SELECT 'nullable argument';
SELECT countIf(nv, x IS NOT NULL), sumIf(nv, x IS NOT NULL) FROM projection_null_check_removed_if;
SELECT g, count(nv), sum(nv) FROM projection_null_check_removed_if GROUP BY g ORDER BY g;

SELECT 'turned off';
SELECT countIf(x IS NOT NULL) FROM projection_null_check_removed_if
SETTINGS force_optimize_projection = 1, optimize_use_projections_with_folded_null_checks = 0; -- { serverError PROJECTION_NOT_USED }

DROP TABLE projection_null_check_removed_if;

-- A part whose states were calculated while `x` was nullable does not record `x`, and its states of
-- `countIf(x IS NOT NULL)` are not the states of `count()`: every `x` was NULL then. The column became non-nullable
-- without a mutation of the part, because the part does not store it. Such a part is read from the table.
SELECT 'nullable when written';
CREATE TABLE projection_null_check_removed_if (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES projection_null_check_removed_if;
INSERT INTO projection_null_check_removed_if VALUES (1, 10), (2, 20);
ALTER TABLE projection_null_check_removed_if ADD COLUMN x Nullable(String);
ALTER TABLE projection_null_check_removed_if ADD PROJECTION p (SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL));
SYSTEM START MERGES projection_null_check_removed_if;
ALTER TABLE projection_null_check_removed_if MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SYSTEM STOP MERGES projection_null_check_removed_if;
ALTER TABLE projection_null_check_removed_if MODIFY COLUMN x String DEFAULT '' SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'projection_null_check_removed_if' SYNC FORMAT Null;
INSERT INTO projection_null_check_removed_if VALUES (3, 30, 'c');
SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
SETTINGS optimize_use_projections = 0;
SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
SETTINGS force_optimize_projection_name = 'p';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
    SETTINGS force_optimize_projection_name = 'p', enable_parallel_replicas = 0);
-- A merge rebuilds the projection of such a part, and the merged part is read from the projection.
SYSTEM START MERGES projection_null_check_removed_if;
OPTIMIZE TABLE projection_null_check_removed_if FINAL;
SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
SETTINGS force_optimize_projection_name = 'p';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(x IS NOT NULL), sumIf(v, x IS NOT NULL) FROM projection_null_check_removed_if
    SETTINGS force_optimize_projection_name = 'p', enable_parallel_replicas = 0);
DROP TABLE projection_null_check_removed_if;
