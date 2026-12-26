-- Reading a projection through `mergeTreeProjection` must build IN-subquery sets referenced by the
-- parent table's row policy instead of failing with `Not-ready Set` (`LOGICAL_ERROR`).

DROP ROW POLICY IF EXISTS rp_proj_in ON t_proj_rls_in;
DROP ROW POLICY IF EXISTS rp_proj_in_restrictive ON t_proj_rls_in;
DROP TABLE IF EXISTS t_proj_rls_in;
DROP TABLE IF EXISTS t_proj_rls_allowed;
DROP TABLE IF EXISTS t_proj_rls_blocked;
DROP TABLE IF EXISTS t_proj_rls_empty;

CREATE TABLE t_proj_rls_in
(
    id UInt32,
    s String,
    PROJECTION pr (SELECT id, s ORDER BY id)
)
ENGINE = MergeTree
ORDER BY tuple();

CREATE TABLE t_proj_rls_allowed (id UInt32) ENGINE = Memory;
CREATE TABLE t_proj_rls_blocked (id UInt32) ENGINE = Memory;
CREATE TABLE t_proj_rls_empty (id UInt32, PROJECTION pr (SELECT id ORDER BY id)) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_proj_rls_in VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four');
INSERT INTO t_proj_rls_allowed VALUES (1), (2), (3);
INSERT INTO t_proj_rls_blocked VALUES (2);

CREATE ROW POLICY rp_proj_in ON t_proj_rls_in FOR SELECT USING id IN (SELECT id FROM t_proj_rls_allowed) TO ALL;

SELECT 'direct_in';
SELECT id, s FROM t_proj_rls_in ORDER BY id;

SELECT 'proj_in';
SELECT id, s FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') ORDER BY id;

SELECT 'proj_non_policy_col';
SELECT s FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') ORDER BY s;

SELECT 'proj_count';
SELECT count() FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr');

SELECT 'proj_limit';
SELECT id FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') ORDER BY id LIMIT 2;

SELECT 'proj_prewhere';
SELECT id FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') PREWHERE s != 'three' ORDER BY id;

SELECT 'proj_subquery';
SELECT count() FROM (SELECT id FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr'));

SELECT 'proj_join';
SELECT p.id, a.id
FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') AS p
INNER JOIN t_proj_rls_allowed AS a ON p.id = a.id
ORDER BY p.id;

-- Add a restrictive policy with `NOT IN (SELECT ...)` on top of the permissive policy.
CREATE ROW POLICY rp_proj_in_restrictive ON t_proj_rls_in AS RESTRICTIVE FOR SELECT
USING id NOT IN (SELECT id FROM t_proj_rls_blocked) TO ALL;

SELECT 'proj_permissive_and_restrictive';
SELECT id, s FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr') ORDER BY id;

-- Empty allow-list table returns zero rows cleanly.
TRUNCATE TABLE t_proj_rls_allowed;

SELECT 'proj_empty_set';
SELECT count() FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_in', 'pr');

-- Empty projection table with IN-subquery row policy returns zero rows cleanly.
CREATE ROW POLICY rp_proj_empty ON t_proj_rls_empty FOR SELECT USING id IN (SELECT id FROM t_proj_rls_blocked) TO ALL;

SELECT 'proj_empty_table';
SELECT count() FROM mergeTreeProjection(currentDatabase(), 't_proj_rls_empty', 'pr');

DROP ROW POLICY rp_proj_in ON t_proj_rls_in;
DROP ROW POLICY rp_proj_in_restrictive ON t_proj_rls_in;
DROP ROW POLICY rp_proj_empty ON t_proj_rls_empty;
DROP TABLE t_proj_rls_in;
DROP TABLE t_proj_rls_allowed;
DROP TABLE t_proj_rls_blocked;
DROP TABLE t_proj_rls_empty;
