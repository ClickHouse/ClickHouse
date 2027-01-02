-- Tags: long
-- long: the flaky check runs one copy per CPU, which stretches its many merges and part_log flushes past
--   the 180s cap for untagged tests.

-- https://github.com/ClickHouse/ClickHouse/issues/111076
-- A column added by ALTER after a projection part was written is missing from that part, and its default
-- is filled on read and on merge. The projection part can be used only if that default can be evaluated
-- there; otherwise reads must fall back to the parent part and merges must rebuild the projection instead
-- of failing with UNKNOWN_IDENTIFIER on the missing dependency.

-- The projections here select an ALIAS column, so building them on INSERT requires the alias to be
-- resolved, which optimize_respect_aliases=0 skips.
-- Random settings limits: optimize_respect_aliases=(1, 1)

-- Read-in-order on the base table would decline the forced projections in this test.
SET optimize_read_in_order = 0;

-- late-add whose default references a non-stored column (issue #111076): a column added after
-- the part was written is missing from both parts (a legitimate late-add), but its DEFAULT
-- expression references `f`, which the projection part does not store. The default cannot be
-- evaluated on the projection part, so the read must fall back to the parent and the merge must
-- rebuild the projection instead of failing with UNKNOWN_IDENTIFIER on the missing dependency.
DROP TABLE IF EXISTS t_proj_alias_default_drift;

CREATE TABLE t_proj_alias_default_drift
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_alias_default_drift (a, b, f) VALUES (1, 100, 5);

ALTER TABLE t_proj_alias_default_drift ADD COLUMN d UInt64 DEFAULT f * 10;
ALTER TABLE t_proj_alias_default_drift MODIFY COLUMN c UInt64 ALIAS d + 1;

-- the drifted part must be served from the parent (c = d + 1 = f * 10 + 1 = 51)
SELECT 'default-drift read after drift', a, c FROM t_proj_alias_default_drift ORDER BY a;

-- forcing the projection cannot use the drifted part
SELECT a, c FROM t_proj_alias_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- merging must rebuild the projection from the parent instead of throwing on the missing `f`
OPTIMIZE TABLE t_proj_alias_default_drift FINAL;

SELECT 'default-drift read after merge', a, c FROM t_proj_alias_default_drift ORDER BY a;

SELECT a, c FROM t_proj_alias_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'default-drift part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_alias_default_drift' AND active ORDER BY name, column;

DROP TABLE t_proj_alias_default_drift;

-- same as above but with a MATERIALIZED (not DEFAULT) expression over the non-stored `f`; the fixed
-- path is shared (ColumnDefault::expression), so the guard must route to the parent here too
DROP TABLE IF EXISTS t_proj_mat_default_drift;

CREATE TABLE t_proj_mat_default_drift
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_mat_default_drift (a, b, f) VALUES (1, 100, 7);

ALTER TABLE t_proj_mat_default_drift ADD COLUMN d UInt64 MATERIALIZED f * 10;
ALTER TABLE t_proj_mat_default_drift MODIFY COLUMN c UInt64 ALIAS d + 1;

-- read falls back to the parent (c = d + 1 = f * 10 + 1 = 71); forcing the projection cannot use it
SELECT 'mat-drift read after drift', a, c FROM t_proj_mat_default_drift ORDER BY a;

SELECT a, c FROM t_proj_mat_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- merging must rebuild the projection from the parent instead of throwing on the missing `f`
OPTIMIZE TABLE t_proj_mat_default_drift FINAL;

SELECT 'mat-drift read after merge', a, c FROM t_proj_mat_default_drift ORDER BY a;

-- a plain read would also be correct if the projection had merely been dropped, so pin that it was
-- rebuilt: it is usable again, materializes the current column set, and no stale part was merged
SELECT 'mat-drift forced after merge', a, c FROM t_proj_mat_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'mat-drift part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_mat_default_drift' AND active ORDER BY name, column;

SYSTEM FLUSH LOGS part_log;

SELECT 'mat-drift rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_mat_default_drift'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_mat_default_drift;

-- orphaned-but-stored dependency (sibling of #111076): the late-added `d DEFAULT b * 10` references
-- `b`, which the projection part still physically stores but which is no longer a current projection
-- column after the alias `c` is re-pointed off it (the projection now materializes {a, d}). The read
-- path resolves the default against the current projection columns, so `b` is unresolvable there even
-- though it is physically present; the read must fall back to the parent and the merge must rebuild.
DROP TABLE IF EXISTS t_proj_orphaned_stored_dep;

CREATE TABLE t_proj_orphaned_stored_dep
(
    a UInt64,
    b UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

-- the projection part materializes {a, b} (b is the alias source)
INSERT INTO t_proj_orphaned_stored_dep (a, b) VALUES (1, 100);

-- add d (its default references the still-stored b) then re-point c off b onto d: the projection now
-- needs {a, d}, so b stays physically in the part but is no longer a current projection column
ALTER TABLE t_proj_orphaned_stored_dep ADD COLUMN d UInt64 DEFAULT b * 10;
ALTER TABLE t_proj_orphaned_stored_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

-- the drifted part must be served from the parent (c = d + 1 = b * 10 + 1 = 1001)
SELECT 'orphaned-dep read after drift', a, c FROM t_proj_orphaned_stored_dep ORDER BY a;

-- forcing the projection cannot use the drifted part
SELECT a, c FROM t_proj_orphaned_stored_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- merging must rebuild the projection from the parent instead of throwing on the orphaned `b`
OPTIMIZE TABLE t_proj_orphaned_stored_dep FINAL;

SELECT 'orphaned-dep read after merge', a, c FROM t_proj_orphaned_stored_dep ORDER BY a;

SELECT a, c FROM t_proj_orphaned_stored_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_orphaned_stored_dep;

-- unfillable-default drift under deduplicate_merge_projection_mode='ignore': IGNORE tolerates stale
-- projection answers but must not wedge merges. A late-add whose default references a column the
-- projection part cannot resolve (never-stored `f` here) still throws UNKNOWN_IDENTIFIER if its stale
-- part is merged, so this sub-case must rebuild even under IGNORE (other misses stay merge-tolerant).
DROP TABLE IF EXISTS t_proj_ignore_default_drift;

CREATE TABLE t_proj_ignore_default_drift
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a SETTINGS deduplicate_merge_projection_mode = 'ignore';

-- Two parts must reach the tested OPTIMIZE as separate drifted parts, so hold background merges off
-- until the drift is in place; otherwise a background merge could consume them before the OPTIMIZE and
-- the fixed multi-part merge branch would not be exercised.
SYSTEM STOP MERGES t_proj_ignore_default_drift;

INSERT INTO t_proj_ignore_default_drift (a, b, f) VALUES (1, 100, 5);
INSERT INTO t_proj_ignore_default_drift (a, b, f) VALUES (2, 200, 6);

ALTER TABLE t_proj_ignore_default_drift ADD COLUMN d UInt64 DEFAULT f * 10;
ALTER TABLE t_proj_ignore_default_drift MODIFY COLUMN c UInt64 ALIAS d + 1;

-- read falls back to the parent (c = d + 1 = f * 10 + 1)
SELECT 'ignore-drift read after drift', a, c FROM t_proj_ignore_default_drift ORDER BY a;

-- the merge must rebuild instead of throwing UNKNOWN_IDENTIFIER on the missing `f` even under IGNORE
SYSTEM START MERGES t_proj_ignore_default_drift;
OPTIMIZE TABLE t_proj_ignore_default_drift FINAL;

SELECT 'ignore-drift read after merge', a, c FROM t_proj_ignore_default_drift ORDER BY a;

-- the rebuilt projection part materializes the current projection columns {a, d}, not the stale set
SELECT 'ignore-drift part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_ignore_default_drift' AND active ORDER BY name, column;

DROP TABLE t_proj_ignore_default_drift;

-- same, but the missing projection column is one the PARENT part stores. That is an
-- IGNORE-tolerable miss on its own, so the scan must not stop at it: its default still reads the
-- non-stored `f`, and merging the stale part throws UNKNOWN_IDENTIFIER on that dependency.
DROP TABLE IF EXISTS t_proj_ignore_parent_stored_dep;

CREATE TABLE t_proj_ignore_parent_stored_dep
(
    a UInt64,
    b UInt64,
    f UInt64,
    d UInt64 DEFAULT f * 10,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a SETTINGS deduplicate_merge_projection_mode = 'ignore';

SYSTEM STOP MERGES t_proj_ignore_parent_stored_dep;

INSERT INTO t_proj_ignore_parent_stored_dep (a, b, f) VALUES (1, 100, 5);
INSERT INTO t_proj_ignore_parent_stored_dep (a, b, f) VALUES (2, 200, 6);

-- `d` predates the parts, so the parent stores it; re-pointing the alias makes the projection
-- require `d`, which its own part never stored
ALTER TABLE t_proj_ignore_parent_stored_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

SELECT 'ignore-parent-stored read after drift', a, c FROM t_proj_ignore_parent_stored_dep ORDER BY a;

SYSTEM START MERGES t_proj_ignore_parent_stored_dep;
OPTIMIZE TABLE t_proj_ignore_parent_stored_dep FINAL;

SELECT 'ignore-parent-stored read after merge', a, c FROM t_proj_ignore_parent_stored_dep ORDER BY a;

-- reading the parent rows would also succeed if the projection were merely dropped, so pin that the
-- projection was rebuilt and now materializes the current column set
SELECT 'ignore-parent-stored part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_ignore_parent_stored_dep' AND active ORDER BY name, column;

SYSTEM FLUSH LOGS part_log;

SELECT 'ignore-parent-stored rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_ignore_parent_stored_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_ignore_parent_stored_dep;

-- subcolumn default dependency: the late-added `d DEFAULT n.x` references the subcolumn `n.x` of the
-- tuple `n`, which the projection part stores and which is still a current projection column. The part
-- resolves subcolumns, so the default IS fillable there; the fillability check must accept a stored
-- current subcolumn (not just an exact top-level column) and keep the projection usable rather than
-- routing to the parent and rebuilding on merge.
DROP TABLE IF EXISTS t_proj_subcol_default_dep;

CREATE TABLE t_proj_subcol_default_dep
(
    a UInt64,
    n Tuple(x UInt64, y UInt64),
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, n, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_subcol_default_dep (a, n) VALUES (1, (100, 200));

-- add d whose default reads the subcolumn n.x (n stays stored and current)
ALTER TABLE t_proj_subcol_default_dep ADD COLUMN d UInt64 DEFAULT n.x;
ALTER TABLE t_proj_subcol_default_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

-- c = d + 1 = n.x + 1 = 101; the projection stays usable because n.x is fillable from the stored n
SELECT 'subcol-dep read after drift', a, c FROM t_proj_subcol_default_dep ORDER BY a;

SELECT 'subcol-dep force projection', a, c FROM t_proj_subcol_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a second part, so the OPTIMIZE below merges two projection parts instead of trivially rewriting one
INSERT INTO t_proj_subcol_default_dep (a, n) VALUES (2, (300, 400));

-- merging keeps the projection (no needless rebuild) and stays correct
OPTIMIZE TABLE t_proj_subcol_default_dep FINAL;

SELECT 'subcol-dep read after merge', a, c FROM t_proj_subcol_default_dep ORDER BY a;

SELECT 'subcol-dep force projection after merge', a, c FROM t_proj_subcol_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- merging and rebuilding yield the same values here, so a result-only assertion cannot tell them
-- apart: assert the discriminating profile events to pin that the projection was merged
SYSTEM FLUSH LOGS part_log;

SELECT 'subcol-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_subcol_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_subcol_default_dep;

-- the drifted counterpart of the case above (the reason the fillability check must resolve a
-- subcolumn through its column in storage): the projection now requires the SUBCOLUMN `g.x`, whose
-- base `g` is a late-added column with a default reading the non-stored `f`. A subcolumn carries no
-- default of its own, so an exact-name default lookup finds none, wrongly declares `g.x` fillable,
-- and the read throws UNKNOWN_IDENTIFIER on `f` instead of routing to the parent.
DROP TABLE IF EXISTS t_proj_subcol_unfillable_dep;

CREATE TABLE t_proj_subcol_unfillable_dep
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_subcol_unfillable_dep (a, b, f) VALUES (1, 100, 7);

ALTER TABLE t_proj_subcol_unfillable_dep ADD COLUMN g Tuple(x UInt64) DEFAULT tuple(f);
ALTER TABLE t_proj_subcol_unfillable_dep MODIFY COLUMN c UInt64 ALIAS tupleElement(g, 'x') + 1;

-- served from the parent: c = g.x + 1 = f + 1 = 8
SELECT 'subcol-unfillable read after drift', a, c FROM t_proj_subcol_unfillable_dep ORDER BY a;

SELECT a, c FROM t_proj_subcol_unfillable_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the merge must rebuild rather than throw on the missing `f`
OPTIMIZE TABLE t_proj_subcol_unfillable_dep FINAL;

SELECT 'subcol-unfillable read after merge', a, c FROM t_proj_subcol_unfillable_dep ORDER BY a;

SELECT 'subcol-unfillable forced after merge', a, c FROM t_proj_subcol_unfillable_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'subcol-unfillable part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_subcol_unfillable_dep' AND active ORDER BY name, column;

SYSTEM FLUSH LOGS part_log;

SELECT 'subcol-unfillable rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_subcol_unfillable_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_subcol_unfillable_dep;

-- same but with an array-size subcolumn (`arr.size0`): a fixed physical subcolumn with its own stream,
-- fillable from the stored current `arr`, so the projection must stay usable here too
DROP TABLE IF EXISTS t_proj_arrsize_default_dep;

CREATE TABLE t_proj_arrsize_default_dep
(
    a UInt64,
    arr Array(UInt64),
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_arrsize_default_dep (a, arr) VALUES (1, [10, 20, 30]);

ALTER TABLE t_proj_arrsize_default_dep ADD COLUMN d UInt64 DEFAULT arr.size0;
ALTER TABLE t_proj_arrsize_default_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

-- c = d + 1 = length(arr) + 1 = 4; projection stays usable (arr.size0 fillable from stored arr)
SELECT 'arrsize-dep read after drift', a, c FROM t_proj_arrsize_default_dep ORDER BY a;

SELECT 'arrsize-dep force projection', a, c FROM t_proj_arrsize_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

INSERT INTO t_proj_arrsize_default_dep (a, arr) VALUES (2, [40, 50]);

OPTIMIZE TABLE t_proj_arrsize_default_dep FINAL;

SELECT 'arrsize-dep read after merge', a, c FROM t_proj_arrsize_default_dep ORDER BY a;

SYSTEM FLUSH LOGS part_log;

SELECT 'arrsize-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_arrsize_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_arrsize_default_dep;

-- a CHAIN of late-added defaults is fillable: the reader synthesizes a missing dependency from its
-- own default in turn, so `d DEFAULT e + 1` over `e DEFAULT 42` is evaluable on the projection part
-- and the projection must stay usable (a non-recursive fillability check declines it and needlessly
-- rebuilds, which is a silent loss of projection use with unchanged query results)
DROP TABLE IF EXISTS t_proj_chain_default_dep;

CREATE TABLE t_proj_chain_default_dep
(
    a UInt64,
    PROJECTION p (SELECT * ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_chain_default_dep VALUES (1);

ALTER TABLE t_proj_chain_default_dep ADD COLUMN e UInt64 DEFAULT 42;
ALTER TABLE t_proj_chain_default_dep ADD COLUMN d UInt64 DEFAULT e + 1;

SELECT 'chain-dep read', a, d FROM t_proj_chain_default_dep ORDER BY a;

SELECT 'chain-dep force projection', a, d FROM t_proj_chain_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

INSERT INTO t_proj_chain_default_dep (a) VALUES (2);

OPTIMIZE TABLE t_proj_chain_default_dep FINAL;

SELECT 'chain-dep force projection after merge', a, d FROM t_proj_chain_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'chain-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_chain_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_chain_default_dep;

-- two branches of one default sharing a dependency (`d -> {e, f} -> g`): resolving the first branch
-- must not leave `g` marked as in-progress, or the second branch is misread as a cycle and the
-- projection is needlessly abandoned
DROP TABLE IF EXISTS t_proj_shared_default_dep;

CREATE TABLE t_proj_shared_default_dep
(
    a UInt64,
    PROJECTION p (SELECT * ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shared_default_dep VALUES (1);

ALTER TABLE t_proj_shared_default_dep ADD COLUMN g UInt64 DEFAULT 42;
ALTER TABLE t_proj_shared_default_dep ADD COLUMN e UInt64 DEFAULT g + 1;
ALTER TABLE t_proj_shared_default_dep ADD COLUMN f UInt64 DEFAULT g + 2;
ALTER TABLE t_proj_shared_default_dep ADD COLUMN d UInt64 DEFAULT e + f;

-- d = (g + 1) + (g + 2) = 87
SELECT 'shared-dep force projection', a, d FROM t_proj_shared_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a second part, so the merge predicate (a separate copy of the same rule) is exercised too
INSERT INTO t_proj_shared_default_dep (a) VALUES (2);

OPTIMIZE TABLE t_proj_shared_default_dep FINAL;

SELECT 'shared-dep force projection after merge', a, d FROM t_proj_shared_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'shared-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_shared_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_shared_default_dep;

-- a lambda's formal parameter is bound during evaluation and is not a column of the table, so it
-- must not be treated as an unresolvable dependency
DROP TABLE IF EXISTS t_proj_lambda_default_dep;

CREATE TABLE t_proj_lambda_default_dep
(
    a UInt64,
    arr Array(UInt64),
    PROJECTION p (SELECT * ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_lambda_default_dep VALUES (1, [1, 2, 3]);

ALTER TABLE t_proj_lambda_default_dep ADD COLUMN d Array(UInt64) DEFAULT arrayMap(x -> x + 1, arr);

SELECT 'lambda-dep force projection', a, d FROM t_proj_lambda_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

INSERT INTO t_proj_lambda_default_dep (a, arr) VALUES (2, [10, 20]);

OPTIMIZE TABLE t_proj_lambda_default_dep FINAL;

SELECT 'lambda-dep force projection after merge', a, d FROM t_proj_lambda_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'lambda-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_lambda_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_lambda_default_dep;

-- the formal's name may also be a table column the projection does not store: masking the formal
-- is what keeps it from being read as a dependency on that column, which would decline the
-- projection even though the default is evaluated from `arr` alone
DROP TABLE IF EXISTS t_proj_lambda_shadow_default_dep;

CREATE TABLE t_proj_lambda_shadow_default_dep
(
    a UInt64,
    x UInt64,
    arr Array(UInt64),
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

SYSTEM STOP MERGES t_proj_lambda_shadow_default_dep;

INSERT INTO t_proj_lambda_shadow_default_dep (a, x, arr) VALUES (1, 5, [1, 2, 3]);
INSERT INTO t_proj_lambda_shadow_default_dep (a, x, arr) VALUES (2, 6, [10, 20]);

ALTER TABLE t_proj_lambda_shadow_default_dep ADD COLUMN d Array(UInt64) DEFAULT arrayMap(x -> x + 1, arr);
ALTER TABLE t_proj_lambda_shadow_default_dep MODIFY COLUMN c UInt64 ALIAS length(d);

SELECT 'lambda-shadow-dep force projection', a, c FROM t_proj_lambda_shadow_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM START MERGES t_proj_lambda_shadow_default_dep;

OPTIMIZE TABLE t_proj_lambda_shadow_default_dep FINAL;

SELECT 'lambda-shadow-dep force projection after merge', a, c FROM t_proj_lambda_shadow_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'lambda-shadow-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_lambda_shadow_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_lambda_shadow_default_dep;

-- the same for a field of the formal: `x.y` under `x -> ...` reads the lambda argument, not the
-- subcolumn of the table column `x`, which the projection does not store
DROP TABLE IF EXISTS t_proj_lambda_tuple_field_default_dep;

CREATE TABLE t_proj_lambda_tuple_field_default_dep
(
    a UInt64,
    x Tuple(y UInt64),
    arr Array(Tuple(y UInt64)),
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

SYSTEM STOP MERGES t_proj_lambda_tuple_field_default_dep;

INSERT INTO t_proj_lambda_tuple_field_default_dep (a, x, arr) VALUES (1, (99), [(7)]);
INSERT INTO t_proj_lambda_tuple_field_default_dep (a, x, arr) VALUES (2, (98), [(10)]);

ALTER TABLE t_proj_lambda_tuple_field_default_dep ADD COLUMN d Array(UInt64) DEFAULT arrayMap(x -> x.y + 1, arr);
ALTER TABLE t_proj_lambda_tuple_field_default_dep MODIFY COLUMN c UInt64 ALIAS d[1];

-- c = d[1] = arr[1].y + 1 = 8 / 11, filled from the projection part, which stores `arr`
SELECT 'lambda-tuple-field-dep force projection', a, c FROM t_proj_lambda_tuple_field_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM START MERGES t_proj_lambda_tuple_field_default_dep;

OPTIMIZE TABLE t_proj_lambda_tuple_field_default_dep FINAL;

SELECT 'lambda-tuple-field-dep force projection after merge', a, c FROM t_proj_lambda_tuple_field_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'lambda-tuple-field-dep merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_lambda_tuple_field_default_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_lambda_tuple_field_default_dep;

-- must-not-act counterpart: outside the lambda, `x.y` is the subcolumn of the table column `x`, which
-- the parent part stores and the projection part does not, so the read routes to the parent
DROP TABLE IF EXISTS t_proj_lambda_tuple_field_outer_dep;

CREATE TABLE t_proj_lambda_tuple_field_outer_dep
(
    a UInt64,
    x Tuple(y UInt64),
    arr Array(Tuple(y UInt64)),
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_lambda_tuple_field_outer_dep (a, x, arr) VALUES (1, (99), [(7)]), (2, (98), [(10)]);

ALTER TABLE t_proj_lambda_tuple_field_outer_dep ADD COLUMN d UInt64 DEFAULT arrayMap(x -> x.y, arr)[1] + x.y;
ALTER TABLE t_proj_lambda_tuple_field_outer_dep MODIFY COLUMN c UInt64 ALIAS d;

-- served from the parent: c = d = arr[1].y + x.y = 106 / 108
SELECT 'lambda-tuple-field-outer-dep read after drift', a, c FROM t_proj_lambda_tuple_field_outer_dep ORDER BY a;

SELECT a, c FROM t_proj_lambda_tuple_field_outer_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_proj_lambda_tuple_field_outer_dep;

-- must-not-act counterpart: a chain that bottoms out in a column the projection part does NOT store
-- is still unfillable, so the read routes to the parent and the merge rebuilds
DROP TABLE IF EXISTS t_proj_chain_unfillable_dep;

CREATE TABLE t_proj_chain_unfillable_dep
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_chain_unfillable_dep (a, b, f) VALUES (1, 100, 5);

ALTER TABLE t_proj_chain_unfillable_dep ADD COLUMN e UInt64 DEFAULT f * 2;
ALTER TABLE t_proj_chain_unfillable_dep ADD COLUMN d UInt64 DEFAULT e + 1;
ALTER TABLE t_proj_chain_unfillable_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

-- c = d + 1 = (f * 2 + 1) + 1 = 12, served from the parent
SELECT 'chain-unfillable read after drift', a, c FROM t_proj_chain_unfillable_dep ORDER BY a;

SELECT a, c FROM t_proj_chain_unfillable_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

OPTIMIZE TABLE t_proj_chain_unfillable_dep FINAL;

SELECT 'chain-unfillable read after merge', a, c FROM t_proj_chain_unfillable_dep ORDER BY a;

SELECT 'chain-unfillable forced after merge', a, c FROM t_proj_chain_unfillable_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'chain-unfillable part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_chain_unfillable_dep' AND active ORDER BY name, column;

SYSTEM FLUSH LOGS part_log;

SELECT 'chain-unfillable rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_chain_unfillable_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_chain_unfillable_dep;


-- a dependency that is a CURRENT projection column but which the PARENT part still stores is drift
-- (case (3)), not a late-add (case (4)): the projection part lacks it, so evaluating the default there
-- would substitute a type default while the parent path reads the real values, and the two paths
-- disagree. Here `d DEFAULT x * 10` becomes required through the alias `c`, while a sibling alias `e`
-- makes `x` a current projection column; the stale part stores neither `d` nor `x`, but the parent
-- stores `x`, so the projection must not be used and the merge must rebuild.
DROP TABLE IF EXISTS t_proj_parent_stored_dep_drift;

CREATE TABLE t_proj_parent_stored_dep_drift
(
    a UInt64,
    x UInt64,
    c UInt64 ALIAS a + 1,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

SYSTEM STOP MERGES t_proj_parent_stored_dep_drift;

-- both aliases resolve to `a`, so the projection part materializes {a} only
INSERT INTO t_proj_parent_stored_dep_drift (a, x) VALUES (1, 7);
INSERT INTO t_proj_parent_stored_dep_drift (a, x) VALUES (2, 9);

ALTER TABLE t_proj_parent_stored_dep_drift ADD COLUMN d UInt64 DEFAULT x * 10;
ALTER TABLE t_proj_parent_stored_dep_drift MODIFY COLUMN c UInt64 ALIAS d + 1;
ALTER TABLE t_proj_parent_stored_dep_drift MODIFY COLUMN e UInt64 ALIAS x + 2;

-- served from the parent: c = d + 1 = x * 10 + 1 = 71 / 91 (not 1 from a default-filled x)
SELECT 'parent-stored-dep read after drift', a, c FROM t_proj_parent_stored_dep_drift ORDER BY a;

SELECT a, c FROM t_proj_parent_stored_dep_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the merge must rebuild from the parent instead of baking the default-filled `x` into the part
SYSTEM START MERGES t_proj_parent_stored_dep_drift;
OPTIMIZE TABLE t_proj_parent_stored_dep_drift FINAL;

SELECT 'parent-stored-dep read after merge', a, c FROM t_proj_parent_stored_dep_drift ORDER BY a;

SELECT 'parent-stored-dep forced after merge', a, c FROM t_proj_parent_stored_dep_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'parent-stored-dep rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_parent_stored_dep_drift'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_parent_stored_dep_drift;

-- the merge-side counterpart of the case above, which is what pins the merge copy of the rule.
-- Under the default mode the read-side check already routes such a query to the parent, so the
-- merged part's contents are not observable; under 'ignore' the stale part IS merged and read, so a
-- merge that treats the parent-stored `x` as fillable bakes a default-filled `x` into the projection
-- part and every later projection read returns `c = 1` instead of `x * 10 + 1`.
DROP TABLE IF EXISTS t_proj_ignore_parent_stored_dep_drift;

CREATE TABLE t_proj_ignore_parent_stored_dep_drift
(
    a UInt64,
    x UInt64,
    c UInt64 ALIAS a + 1,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY a SETTINGS deduplicate_merge_projection_mode = 'ignore';

SYSTEM STOP MERGES t_proj_ignore_parent_stored_dep_drift;

INSERT INTO t_proj_ignore_parent_stored_dep_drift (a, x) VALUES (1, 7);
INSERT INTO t_proj_ignore_parent_stored_dep_drift (a, x) VALUES (2, 9);

ALTER TABLE t_proj_ignore_parent_stored_dep_drift ADD COLUMN d UInt64 DEFAULT x * 10;
ALTER TABLE t_proj_ignore_parent_stored_dep_drift MODIFY COLUMN c UInt64 ALIAS d + 1;
ALTER TABLE t_proj_ignore_parent_stored_dep_drift MODIFY COLUMN e UInt64 ALIAS x + 2;

SYSTEM START MERGES t_proj_ignore_parent_stored_dep_drift;
OPTIMIZE TABLE t_proj_ignore_parent_stored_dep_drift FINAL;

-- the projection was rebuilt, so it materializes the current column set including `x`
SELECT 'ignore-parent-stored-dep part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_ignore_parent_stored_dep_drift' AND active ORDER BY name, column;

-- both paths agree: c = d + 1 = x * 10 + 1 (a stale merge would answer 1 from the projection)
SELECT 'ignore-parent-stored-dep parent path', a, c FROM t_proj_ignore_parent_stored_dep_drift ORDER BY a
SETTINGS optimize_use_projections = 0;

SELECT 'ignore-parent-stored-dep forced after merge', a, c FROM t_proj_ignore_parent_stored_dep_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_ignore_parent_stored_dep_drift;

-- a projection stores only the physical columns its query resolves to, so no projection part holds a
-- selected ALIAS. A default depending on one (`d DEFAULT c + 1`) is never fillable there: the reader
-- resolves it against the projection's own columns and throws UNKNOWN_IDENTIFIER.
DROP TABLE IF EXISTS t_proj_alias_backed_dep;

CREATE TABLE t_proj_alias_backed_dep
(
    a UInt64,
    b UInt64,
    c UInt64 ALIAS b * 10,
    e UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, b, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

SYSTEM STOP MERGES t_proj_alias_backed_dep;

-- the alias `c` resolves to `b`, so the projection part materializes {a, b} and never `c` itself
INSERT INTO t_proj_alias_backed_dep (a, b) VALUES (1, 7);

SELECT 'alias-backed-dep part columns before drift', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_alias_backed_dep' AND active ORDER BY name, column;

ALTER TABLE t_proj_alias_backed_dep ADD COLUMN d UInt64 DEFAULT c + 1;
ALTER TABLE t_proj_alias_backed_dep MODIFY COLUMN e UInt64 ALIAS d + 1;

-- served from the parent: e = d + 1 = (b * 10 + 1) + 1 = 72
SELECT 'alias-backed-dep read after drift', a, e FROM t_proj_alias_backed_dep ORDER BY a;

SELECT a, e FROM t_proj_alias_backed_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- `b` being requested alongside does not make `c` resolvable: the default is evaluated against the
-- projection part's own columns, not the query's
SELECT a, b, e FROM t_proj_alias_backed_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the merge rebuilds, so the rebuilt part materializes `d` (a merge of the stale part would bake in
-- a default-filled `d`) and the projection becomes usable again
SYSTEM START MERGES t_proj_alias_backed_dep;
OPTIMIZE TABLE t_proj_alias_backed_dep FINAL;

SELECT 'alias-backed-dep part columns after merge', name, column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_alias_backed_dep' AND active ORDER BY name, column;

SELECT 'alias-backed-dep parent path after merge', a, e FROM t_proj_alias_backed_dep ORDER BY a
SETTINGS optimize_use_projections = 0;

SELECT 'alias-backed-dep forced after merge', a, e FROM t_proj_alias_backed_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'alias-backed-dep rebuilt not merged',
       sum(ProfileEvents['MergedProjections']), sum(ProfileEvents['RebuiltProjections']) > 0
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_alias_backed_dep'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_alias_backed_dep;

-- a default may name a `Join` table or a dictionary by a bare identifier, which is not a column and is
-- never read from a part, so it must not make an otherwise fillable default unfillable
DROP TABLE IF EXISTS t_proj_joinget_source;
DROP TABLE IF EXISTS t_proj_joinget_default_dep;

CREATE TABLE t_proj_joinget_source (id UInt64, value UInt64) ENGINE = Join(ANY, LEFT, id);
INSERT INTO t_proj_joinget_source VALUES (7, 70), (9, 90);

CREATE TABLE t_proj_joinget_default_dep
(
    a UInt64,
    id UInt64,
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, id, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_joinget_default_dep (a, id) VALUES (1, 7), (2, 9);

ALTER TABLE t_proj_joinget_default_dep ADD COLUMN d UInt64 DEFAULT joinGet({CLICKHOUSE_DATABASE:Identifier}.t_proj_joinget_source, 'value', id);
ALTER TABLE t_proj_joinget_default_dep MODIFY COLUMN c UInt64 ALIAS d + 1;

-- c = d + 1 = 71, 91, filled from the projection part, which stores `id`
SELECT 'joinget-dep read after drift', a, c FROM t_proj_joinget_default_dep ORDER BY a;

SELECT 'joinget-dep force projection', a, c FROM t_proj_joinget_default_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_joinget_default_dep;
DROP TABLE t_proj_joinget_source;

SET allow_reserved_column_names = 1;

-- a physical column may shadow a virtual name such as `_part`; a default over it follows the rules of any
-- other stored column, so the projection part, which does not store it, cannot fill that default
DROP TABLE IF EXISTS t_proj_shadowed_virtual_dep;

CREATE TABLE t_proj_shadowed_virtual_dep
(
    a UInt64,
    _part String,
    c String ALIAS toString(a),
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowed_virtual_dep (a, _part) VALUES (1, 'stored');

ALTER TABLE t_proj_shadowed_virtual_dep ADD COLUMN d String DEFAULT _part;
ALTER TABLE t_proj_shadowed_virtual_dep MODIFY COLUMN c String ALIAS d;

-- served from the parent: c = d = the stored `_part`
SELECT 'shadowed-virtual-dep read after drift', a, c FROM t_proj_shadowed_virtual_dep ORDER BY a;

SELECT a, c FROM t_proj_shadowed_virtual_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the merge rebuilds the projection from the parent instead of throwing on the missing `_part`
OPTIMIZE TABLE t_proj_shadowed_virtual_dep FINAL;

SELECT 'shadowed-virtual-dep read after merge', a, c FROM t_proj_shadowed_virtual_dep ORDER BY a;

SELECT 'shadowed-virtual-dep forced after merge', a, c FROM t_proj_shadowed_virtual_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_shadowed_virtual_dep;

-- the late-added column may itself shadow a virtual name: the projection must not take it for the virtual,
-- so its default, which reads `f` the projection part does not store, sends the read to the parent
DROP TABLE IF EXISTS t_proj_shadowed_virtual_required;

CREATE TABLE t_proj_shadowed_virtual_required
(
    a UInt64,
    f UInt64,
    c String ALIAS toString(a),
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowed_virtual_required (a, f) VALUES (1, 8);

ALTER TABLE t_proj_shadowed_virtual_required ADD COLUMN _part String DEFAULT toString(f);
ALTER TABLE t_proj_shadowed_virtual_required MODIFY COLUMN c String ALIAS _part;

-- served from the parent: c = _part = toString(f) = '8'
SELECT 'shadowed-virtual-required read after drift', a, c FROM t_proj_shadowed_virtual_required ORDER BY a;

SELECT a, c FROM t_proj_shadowed_virtual_required ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

OPTIMIZE TABLE t_proj_shadowed_virtual_required FINAL;

SELECT 'shadowed-virtual-required read after merge', a, c FROM t_proj_shadowed_virtual_required ORDER BY a;

SELECT 'shadowed-virtual-required forced after merge', a, c FROM t_proj_shadowed_virtual_required ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_shadowed_virtual_required;

-- a shadowing column the projection does not have at all would be read there as the virtual (the part name)
DROP TABLE IF EXISTS t_proj_shadowed_virtual_unprojected;

CREATE TABLE t_proj_shadowed_virtual_unprojected
(
    a UInt64,
    PROJECTION p (SELECT a ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowed_virtual_unprojected (a) VALUES (1);

ALTER TABLE t_proj_shadowed_virtual_unprojected ADD COLUMN _part String DEFAULT 'late';

SELECT 'shadowed-virtual-unprojected read', a, _part FROM t_proj_shadowed_virtual_unprojected ORDER BY a;

SELECT a, _part FROM t_proj_shadowed_virtual_unprojected ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_proj_shadowed_virtual_unprojected;

-- a column omitted on insert by `skip_empty_columns_on_insert` is not a late-add: the parent part reads it as
-- the type default it holds, while the projection part would fill its current default
DROP TABLE IF EXISTS t_proj_omitted_on_insert_dep;

CREATE TABLE t_proj_omitted_on_insert_dep
(
    a UInt64,
    x UInt64,
    c UInt64 ALIAS a + 1,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_proj_omitted_on_insert_dep (a, x) VALUES (1, 0), (2, 0);

-- the parent part omits the all-zero `x`
SELECT 'omitted-dep part columns', column FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_proj_omitted_on_insert_dep' AND active ORDER BY column;

ALTER TABLE t_proj_omitted_on_insert_dep MODIFY COLUMN x UInt64 DEFAULT 5;
ALTER TABLE t_proj_omitted_on_insert_dep ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
ALTER TABLE t_proj_omitted_on_insert_dep MODIFY COLUMN c UInt64 ALIAS d;
ALTER TABLE t_proj_omitted_on_insert_dep MODIFY COLUMN e UInt64 ALIAS x + 2;

-- served from the parent: e = x + 2 = 2 (the projection part would fill x = 5)
SELECT 'omitted-dep read after drift', a, e FROM t_proj_omitted_on_insert_dep ORDER BY a;

SELECT a, e FROM t_proj_omitted_on_insert_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the default of `d` reads the omitted `x`, so it is not fillable on the projection part either
SELECT a, c FROM t_proj_omitted_on_insert_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- served from the parent without `x` in the query: c = d = x * 10 + 1 = 1
SELECT 'omitted-dep plain read after drift', a, c FROM t_proj_omitted_on_insert_dep ORDER BY a;

-- the merge rebuilds the projection from the parent: c = d = x * 10 + 1 = 1, e = 2 on both paths
OPTIMIZE TABLE t_proj_omitted_on_insert_dep FINAL;

SELECT 'omitted-dep read after merge', a, c, e FROM t_proj_omitted_on_insert_dep ORDER BY a
SETTINGS optimize_use_projections = 0;

SELECT 'omitted-dep forced after merge', a, c, e FROM t_proj_omitted_on_insert_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_omitted_on_insert_dep;

-- the merge-side counterpart: with `x` itself a projection column, merging the stale part would bake in x = 5
DROP TABLE IF EXISTS t_proj_omitted_on_insert_merge;

CREATE TABLE t_proj_omitted_on_insert_merge
(
    a UInt64,
    x UInt64,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_proj_omitted_on_insert_merge (a, x) VALUES (1, 0), (2, 0);

ALTER TABLE t_proj_omitted_on_insert_merge MODIFY COLUMN x UInt64 DEFAULT 5;
ALTER TABLE t_proj_omitted_on_insert_merge MODIFY COLUMN e UInt64 ALIAS x + 2;

OPTIMIZE TABLE t_proj_omitted_on_insert_merge FINAL;

-- e = x + 2 = 2 from the rebuilt projection
SELECT 'omitted-merge forced after merge', a, e FROM t_proj_omitted_on_insert_merge ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_omitted_on_insert_merge;

-- a missing array of a Nested structure is read as arrays of defaults sized by an array of that structure the
-- part stores: the parent part stores `n.x`, the projection part does not and would read empty arrays
DROP TABLE IF EXISTS t_proj_nested_late_add;

-- horizontal merge: a vertical one fills the never-stored `n.y` without the sizes of the gathered `n.x`
-- (the fill of https://github.com/ClickHouse/ClickHouse/issues/134007), so the rebuilt projection would get []
CREATE TABLE t_proj_nested_late_add
(
    a UInt64,
    b UInt64,
    `n.x` Array(UInt64),
    c UInt64 ALIAS a + 1,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY b
SETTINGS deduplicate_merge_projection_mode = 'ignore', enable_vertical_merge_algorithm = 0;

INSERT INTO t_proj_nested_late_add (a, b, `n.x`) VALUES (1, 1, [7, 8]), (2, 2, [9]);

ALTER TABLE t_proj_nested_late_add ADD COLUMN `n.y` Array(UInt64);
ALTER TABLE t_proj_nested_late_add ADD COLUMN d UInt64 DEFAULT length(n.y);
ALTER TABLE t_proj_nested_late_add MODIFY COLUMN c UInt64 ALIAS d;
ALTER TABLE t_proj_nested_late_add MODIFY COLUMN e UInt64 ALIAS arraySum(arrayMap(v -> v + 1, n.y));

-- served from the parent: n.y = [0, 0], [0], so c = 2, 1 and e = 2, 1
SELECT 'nested-late-add read', a, c, e FROM t_proj_nested_late_add ORDER BY a;

SELECT a, c FROM t_proj_nested_late_add ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT a, e FROM t_proj_nested_late_add ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

-- the merge rebuilds the projection from the parent, also under `ignore`
OPTIMIZE TABLE t_proj_nested_late_add FINAL;

SELECT 'nested-late-add forced after merge', a, c, e FROM t_proj_nested_late_add ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_nested_late_add;

-- the projection stays usable when it stores an array of the structure too, or when arrays share no offsets
DROP TABLE IF EXISTS t_proj_nested_late_add_stored;
DROP TABLE IF EXISTS t_proj_nested_late_add_unshared;

CREATE TABLE t_proj_nested_late_add_stored
(
    a UInt64,
    b UInt64,
    `n.x` Array(UInt64),
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, n.x, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY b;

CREATE TABLE t_proj_nested_late_add_unshared
(
    a UInt64,
    b UInt64,
    `n.x` Array(UInt64),
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY b
SETTINGS share_nested_offsets = 0;

INSERT INTO t_proj_nested_late_add_stored (a, b, `n.x`) VALUES (1, 1, [7, 8]), (2, 2, [9]);
INSERT INTO t_proj_nested_late_add_unshared (a, b, `n.x`) VALUES (1, 1, [7, 8]), (2, 2, [9]);

ALTER TABLE t_proj_nested_late_add_stored ADD COLUMN `n.y` Array(UInt64);
ALTER TABLE t_proj_nested_late_add_stored MODIFY COLUMN e UInt64 ALIAS length(n.y);
ALTER TABLE t_proj_nested_late_add_unshared ADD COLUMN `n.y` Array(UInt64);
ALTER TABLE t_proj_nested_late_add_unshared MODIFY COLUMN e UInt64 ALIAS length(n.y);

-- e = 2, 1 sized by `n.x` on both parts
SELECT 'nested-late-add stored forced', a, e FROM t_proj_nested_late_add_stored ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- e = 0 from empty arrays on both parts
SELECT 'nested-late-add unshared forced', a, e FROM t_proj_nested_late_add_unshared ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_nested_late_add_stored;
DROP TABLE t_proj_nested_late_add_unshared;

-- a stored column `arr.size0` next to an Array `arr`: the projection part stores only `arr`, whose size
-- subcolumn of the same name is not that column, so a default over `arr.size0` is not fillable there
DROP TABLE IF EXISTS t_proj_shadowing_subcolumn_dep;

CREATE TABLE t_proj_shadowing_subcolumn_dep
(
    a UInt64,
    arr Array(UInt64),
    `arr.size0` UInt64,
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowing_subcolumn_dep (a, arr, `arr.size0`) VALUES (1, [1, 2, 3], 100), (2, [1], 200);

ALTER TABLE t_proj_shadowing_subcolumn_dep ADD COLUMN d UInt64 DEFAULT `arr.size0` + 1;
ALTER TABLE t_proj_shadowing_subcolumn_dep MODIFY COLUMN c UInt64 ALIAS d;

-- c = 101, 201 from the stored `arr.size0`, never 4, 2 from the sizes of `arr`
SELECT 'shadowing-subcolumn-dep read', a, c FROM t_proj_shadowing_subcolumn_dep ORDER BY a;

SELECT a, c FROM t_proj_shadowing_subcolumn_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

OPTIMIZE TABLE t_proj_shadowing_subcolumn_dep FINAL;

SELECT 'shadowing-subcolumn-dep forced after merge', a, c FROM t_proj_shadowing_subcolumn_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_shadowing_subcolumn_dep;

-- the same for a column that is not stored at all: a default over `arr.size0` means the `EPHEMERAL` or `ALIAS` column
DROP TABLE IF EXISTS t_proj_shadowing_ephemeral_dep;
DROP TABLE IF EXISTS t_proj_shadowing_alias_dep;

CREATE TABLE t_proj_shadowing_ephemeral_dep
(
    a UInt64,
    f UInt64,
    arr Array(UInt64),
    `arr.size0` UInt64 EPHEMERAL f * 10,
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a
SETTINGS deduplicate_merge_projection_mode = 'ignore';

INSERT INTO t_proj_shadowing_ephemeral_dep (a, f, arr) VALUES (1, 10, [1, 2, 3]), (2, 20, [1]);

ALTER TABLE t_proj_shadowing_ephemeral_dep ADD COLUMN d UInt64 DEFAULT `arr.size0` + 1;
ALTER TABLE t_proj_shadowing_ephemeral_dep MODIFY COLUMN c UInt64 ALIAS d;

SELECT 'shadowing-ephemeral-dep read', a, c FROM t_proj_shadowing_ephemeral_dep ORDER BY a;

SELECT a, c FROM t_proj_shadowing_ephemeral_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

OPTIMIZE TABLE t_proj_shadowing_ephemeral_dep FINAL;

SELECT 'shadowing-ephemeral-dep forced after merge', a, c FROM t_proj_shadowing_ephemeral_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

CREATE TABLE t_proj_shadowing_alias_dep
(
    a UInt64,
    f UInt64,
    arr Array(UInt64),
    `arr.size0` UInt64 ALIAS f * 10,
    c UInt64 ALIAS a + 1,
    PROJECTION p (SELECT a, arr, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowing_alias_dep (a, f, arr) VALUES (1, 10, [1, 2, 3]), (2, 20, [1]);

ALTER TABLE t_proj_shadowing_alias_dep ADD COLUMN d UInt64 DEFAULT `arr.size0` + 1;
ALTER TABLE t_proj_shadowing_alias_dep MODIFY COLUMN c UInt64 ALIAS d;

SELECT a, c FROM t_proj_shadowing_alias_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_proj_shadowing_ephemeral_dep;
DROP TABLE t_proj_shadowing_alias_dep;

-- a query that reads `arr.size0` reads the sizes of `arr`, so only the default of `arr` matters, not that of the
-- `EPHEMERAL` column: `p_g` can fill it, `p_f` cannot
DROP TABLE IF EXISTS t_proj_shadowed_late_array;

CREATE TABLE t_proj_shadowed_late_array
(
    a UInt64,
    f UInt64,
    g UInt64,
    c Array(UInt64) ALIAS [a],
    PROJECTION p_f (SELECT a, f, c ORDER BY a),
    PROJECTION p_g (SELECT a, g, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_shadowed_late_array (a, f, g) VALUES (1, 7, 2), (2, 7, 3);

ALTER TABLE t_proj_shadowed_late_array ADD COLUMN arr Array(UInt64) DEFAULT range(g);
ALTER TABLE t_proj_shadowed_late_array ADD COLUMN `arr.size0` UInt64 EPHEMERAL f;
ALTER TABLE t_proj_shadowed_late_array MODIFY COLUMN c Array(UInt64) ALIAS arr;

SELECT 'shadowed-late-array forced', a, arr.size0 FROM t_proj_shadowed_late_array ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- only `p_f` is a candidate here
SELECT a, arr.size0 FROM t_proj_shadowed_late_array ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, preferred_optimize_projection_name = 'p_f'; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_proj_shadowed_late_array;

-- `MATERIALIZE PROJECTION` uses the same check as the merge, so it rebuilds a part with an unfillable default
DROP TABLE IF EXISTS t_proj_materialize_default_drift;

CREATE TABLE t_proj_materialize_default_drift
(
    a UInt64,
    b UInt64,
    f UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_proj_materialize_default_drift (a, b, f) VALUES (1, 100, 5);

ALTER TABLE t_proj_materialize_default_drift ADD COLUMN d UInt64 DEFAULT f * 10;
ALTER TABLE t_proj_materialize_default_drift MODIFY COLUMN c UInt64 ALIAS d + 1;

SELECT a, c FROM t_proj_materialize_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

ALTER TABLE t_proj_materialize_default_drift MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT 'materialize-default-drift forced', a, c FROM t_proj_materialize_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- the compact part is rewritten as a whole, so the parent and the projection keep the same `d`
ALTER TABLE t_proj_materialize_default_drift MODIFY COLUMN d UInt64 DEFAULT 700;

SELECT 'materialize-default-drift parent', a, c FROM t_proj_materialize_default_drift ORDER BY a
SETTINGS optimize_use_projections = 0;

SELECT 'materialize-default-drift forced', a, c FROM t_proj_materialize_default_drift ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_materialize_default_drift;

-- a default over a whole Nested structure `n` reads all its arrays `n.*`, so the projection part must store each of them
DROP TABLE IF EXISTS t_proj_whole_nested_dep;
DROP TABLE IF EXISTS t_proj_whole_nested_dep_subset;
DROP TABLE IF EXISTS t_proj_whole_nested_dep_stored;
DROP TABLE IF EXISTS t_proj_whole_nested_dep_late;

CREATE TABLE t_proj_whole_nested_dep
(
    a UInt64,
    b UInt64,
    n Nested(x UInt64),
    c UInt64 ALIAS a + 1,
    e UInt64 ALIAS a + 2,
    PROJECTION p (SELECT a, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY b
SETTINGS deduplicate_merge_projection_mode = 'ignore';

INSERT INTO t_proj_whole_nested_dep (a, b, `n.x`) VALUES (1, 10, [7, 8]), (2, 20, [9]);

ALTER TABLE t_proj_whole_nested_dep ADD COLUMN d UInt64 DEFAULT length(n);
ALTER TABLE t_proj_whole_nested_dep MODIFY COLUMN c UInt64 ALIAS d;
ALTER TABLE t_proj_whole_nested_dep MODIFY COLUMN e UInt64 ALIAS arraySum(n.x);

-- the projection has `n.x`, but its part does not store it and would read an empty `n`
SELECT a, c FROM t_proj_whole_nested_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

ALTER TABLE t_proj_whole_nested_dep MODIFY COLUMN e UInt64 ALIAS a + 2;

-- the projection has no array of `n` at all
SELECT a, c FROM t_proj_whole_nested_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT 'whole-nested-dep read', a, c FROM t_proj_whole_nested_dep ORDER BY a
SETTINGS optimize_use_projections = 1;

OPTIMIZE TABLE t_proj_whole_nested_dep FINAL;

SELECT 'whole-nested-dep forced after merge', a, c FROM t_proj_whole_nested_dep ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a projection part with only some arrays of `n` would build a narrower tuple
CREATE TABLE t_proj_whole_nested_dep_subset
(
    a UInt64,
    b UInt64,
    n Nested(x UInt64, y UInt64),
    c String ALIAS toString(a),
    PROJECTION p (SELECT a, n.x, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY b;

CREATE TABLE t_proj_whole_nested_dep_stored
(
    a UInt64,
    b UInt64,
    n Nested(x UInt64, y UInt64),
    c String ALIAS toString(a),
    PROJECTION p (SELECT a, n.x, n.y, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY b;

INSERT INTO t_proj_whole_nested_dep_subset (a, b, `n.x`, `n.y`) VALUES (1, 10, [7, 8], [3, 4]);
INSERT INTO t_proj_whole_nested_dep_stored (a, b, `n.x`, `n.y`) VALUES (1, 10, [7, 8], [3, 4]);

ALTER TABLE t_proj_whole_nested_dep_subset ADD COLUMN d String DEFAULT toString(n);
ALTER TABLE t_proj_whole_nested_dep_stored ADD COLUMN d String DEFAULT toString(n);
ALTER TABLE t_proj_whole_nested_dep_subset MODIFY COLUMN c String ALIAS d;
ALTER TABLE t_proj_whole_nested_dep_stored MODIFY COLUMN c String ALIAS d;

SELECT a, c FROM t_proj_whole_nested_dep_subset ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT 'whole-nested-dep subset read', a, c FROM t_proj_whole_nested_dep_subset ORDER BY a
SETTINGS optimize_use_projections = 1;

SELECT 'whole-nested-dep stored forced', a, c FROM t_proj_whole_nested_dep_stored ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- the projection lists the late-added `n.y` next to `n.x`, the table does not: a read of `d` alone builds `n` from
-- different arrays there, so it must not depend on the projection
CREATE TABLE t_proj_whole_nested_dep_late
(
    a UInt64,
    n Nested(x UInt64),
    b UInt64,
    c String ALIAS toString(a),
    e String ALIAS toString(b),
    PROJECTION p (SELECT a, n.x, c, e ORDER BY a)
)
ENGINE = MergeTree ORDER BY b
SETTINGS index_granularity = 8;

INSERT INTO t_proj_whole_nested_dep_late (a, b, `n.x`) SELECT number, 1000 - number, [7, 8] FROM numbers(1000);

ALTER TABLE t_proj_whole_nested_dep_late ADD COLUMN `n.y` Array(UInt64);
ALTER TABLE t_proj_whole_nested_dep_late ADD COLUMN d String DEFAULT toString(n);
ALTER TABLE t_proj_whole_nested_dep_late MODIFY COLUMN c String ALIAS d;
ALTER TABLE t_proj_whole_nested_dep_late MODIFY COLUMN e String ALIAS toString(n.y);

SELECT 'whole-nested-dep late array, same on both paths',
    (SELECT any(c) FROM t_proj_whole_nested_dep_late WHERE a = 1 SETTINGS optimize_use_projections = 1)
    = (SELECT any(c) FROM t_proj_whole_nested_dep_late WHERE a = 1 SETTINGS optimize_use_projections = 0);

DROP TABLE t_proj_whole_nested_dep;
DROP TABLE t_proj_whole_nested_dep_subset;
DROP TABLE t_proj_whole_nested_dep_stored;
DROP TABLE t_proj_whole_nested_dep_late;

-- columns that share the prefix of `n` without being its arrays: `n` is built from `n.x` alone, which the projection
-- part stores, so it stays usable
DROP TABLE IF EXISTS t_proj_nested_prefix_siblings;

CREATE TABLE t_proj_nested_prefix_siblings
(
    a UInt64,
    n Nested(x UInt64),
    `n.total` UInt64 MATERIALIZED length(n.x),
    `n.alias` Array(UInt64) ALIAS arrayMap(v -> v + 1, n.x),
    `n.ephemeral` Array(UInt64) EPHEMERAL,
    c String ALIAS toString(a),
    PROJECTION p (SELECT a, n.x, c ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_proj_nested_prefix_siblings (a, `n.x`) VALUES (1, [7, 8]);

ALTER TABLE t_proj_nested_prefix_siblings ADD COLUMN d String DEFAULT toString(n);
ALTER TABLE t_proj_nested_prefix_siblings MODIFY COLUMN c String ALIAS d;

SELECT 'nested-prefix-siblings parent', a, c FROM t_proj_nested_prefix_siblings ORDER BY a
SETTINGS optimize_use_projections = 0;

SELECT 'nested-prefix-siblings forced', a, c FROM t_proj_nested_prefix_siblings ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

OPTIMIZE TABLE t_proj_nested_prefix_siblings FINAL;

SELECT 'nested-prefix-siblings forced after merge', a, c FROM t_proj_nested_prefix_siblings ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'nested-prefix-siblings merged not rebuilt',
       sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_nested_prefix_siblings'
  AND event_type = 'MergeParts';

DROP TABLE t_proj_nested_prefix_siblings;
