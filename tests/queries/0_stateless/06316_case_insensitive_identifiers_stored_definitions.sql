-- Stored definitions under `enable_case_insensitive_syntax`.
-- Stored SQL (view bodies, ALIAS/DEFAULT expressions, Distributed definitions) is read exactly as written;
-- only the identifiers of the running query are matched ignoring case.

DROP TABLE IF EXISTS t_as;
DROP TABLE IF EXISTS t_base;
DROP VIEW IF EXISTS v_ci;
DROP TABLE IF EXISTS mv_src;
DROP TABLE IF EXISTS mv_ci;
DROP TABLE IF EXISTS t_def;
DROP TABLE IF EXISTS t_mut;
DROP TABLE IF EXISTS t_ins;
DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_rp;
DROP TABLE IF EXISTS TbMixed;
DROP TABLE IF EXISTS tbmixed_l;
DROP TABLE IF EXISTS t_chk;
DROP TABLE IF EXISTS t_chk_mixed;
DROP TABLE IF EXISTS t_drop;
DROP VIEW IF EXISTS vs;
DROP ROW POLICY IF EXISTS t_rp_pol ON t_rp;

SET enable_case_insensitive_syntax = 1;

SELECT '-- CREATE TABLE AS SELECT lower-cases result column names';
CREATE TABLE t_as ENGINE = MergeTree ORDER BY tuple() AS SELECT 1 AS Mixed, 2 AS UPPER;
SHOW CREATE t_as FORMAT TSVRaw;
SELECT * FROM t_as FORMAT TSVWithNames;
SELECT mixed, UPPER FROM t_as;

SELECT '-- CREATE VIEW keeps the body as written';
CREATE TABLE t_base (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_base VALUES (1, 'alice');
CREATE VIEW v_ci AS SELECT Id, UserName AS MyName FROM t_base;
-- The recorded structure keeps the written case and equals what selecting the view yields.
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'v_ci' ORDER BY position;
SELECT * FROM v_ci FORMAT TSVWithNames;
-- Querying the view with identifiers in another case matches ignoring case; the header reflects the written names.
SELECT id, myname FROM v_ci FORMAT TSVWithNames;
-- The view definition does not depend on the setting state at query time.
SET enable_case_insensitive_syntax = 0;
SELECT * FROM v_ci FORMAT TSVWithNames;
SET enable_case_insensitive_syntax = 1;

SELECT '-- CREATE MATERIALIZED VIEW keeps the body as written';
CREATE TABLE mv_src (Id UInt64, Val UInt64) ENGINE = MergeTree ORDER BY Id;
CREATE MATERIALIZED VIEW mv_ci ENGINE = MergeTree ORDER BY Id AS SELECT Id, sum(Val) AS Total FROM mv_src GROUP BY Id;
INSERT INTO mv_src VALUES (1, 10), (1, 20);
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'mv_ci' ORDER BY position;
SELECT id, total FROM mv_ci FORMAT TSVWithNames;

SELECT '-- DEFAULT and MATERIALIZED are stored as written; an ALIAS is expanded at query time';
CREATE TABLE t_def (Id UInt64, ID UInt64, Computed UInt64 DEFAULT Id + 100, Doubled UInt64 ALIAS Id * 2, Tripled UInt64 MATERIALIZED Id * 3) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_def (Id, ID) VALUES (1, 9);
-- `Computed` (DEFAULT) and `Tripled` (MATERIALIZED) were materialised from the exact column `Id` at insert time.
SELECT computed, tripled FROM t_def;
-- The `Doubled` ALIAS `Id * 2` is expanded into the running query, lower-cased to `id * 2`, and `id` is ambiguous between `Id` and `ID`.
SELECT doubled FROM t_def; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- mutations read their expressions as written';
CREATE TABLE t_mut (Id UInt64, Val UInt64, VAL UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_mut VALUES (1, 10, 100), (2, 0, 1);
-- `Val` binds to the exact column, never the sibling `VAL` (a lowered `val` would be ambiguous).
ALTER TABLE t_mut UPDATE Val = Val + 1 WHERE Id = 1 SETTINGS mutations_sync = 1;
ALTER TABLE t_mut DELETE WHERE Val = 0 SETTINGS mutations_sync = 1;
SELECT * FROM t_mut ORDER BY Id FORMAT TSVWithNames;

SELECT '-- INSERT target name and column list are case-sensitive';
CREATE TABLE t_ins (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO T_INS (Id, UserName) VALUES (1, 'a'); -- { serverError UNKNOWN_TABLE }
INSERT INTO t_ins (id, username) VALUES (1, 'a'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
INSERT INTO t_ins (Id, UserName) VALUES (1, 'a');
-- INSERT SELECT matches by position, not by name.
INSERT INTO t_ins SELECT 2 AS whatever, 'b' AS anything;
SELECT * FROM t_ins ORDER BY Id FORMAT TSVWithNames;

SELECT '-- a row policy USING expression is user text: lower-cased, matched ignoring case';
CREATE TABLE t_rp (Id UInt64, Flag UInt64, FLAG UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_rp VALUES (1, 1, 0), (2, 0, 1);
CREATE ROW POLICY t_rp_pol ON t_rp USING Flag = 1 AS permissive TO ALL;
-- The filter `Flag = 1` is lower-cased to `flag = 1` in the querying session, and `flag` is ambiguous between `Flag` and `FLAG`.
SELECT * FROM t_rp ORDER BY Id FORMAT TSVWithNames; -- { serverError AMBIGUOUS_IDENTIFIER }
DROP ROW POLICY t_rp_pol ON t_rp;

SELECT '-- additional_table_filters is user query text: lower-cased, matched ignoring case';
-- `id` in the filter binds to the real column `Id` ignoring case, so only the matching row survives.
-- (`flag` here would be ambiguous between `Flag` and `FLAG`, exactly like a column in the query text.)
SELECT Id FROM t_rp ORDER BY Id SETTINGS additional_table_filters = {'t_rp' : 'id = 1'};
SELECT Id FROM t_rp ORDER BY Id SETTINGS additional_table_filters = {'t_rp' : 'flag = 1'}; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- additional_table_filters matches a mixed-case table name and an upper-case alias ignoring case';
CREATE TABLE TbMixed (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO TbMixed VALUES (1), (2), (3);
SELECT Id FROM TbMixed ORDER BY Id SETTINGS additional_table_filters = {'tbmixed' : 'id = 1'};
SELECT Id FROM TbMixed AS E ORDER BY Id SETTINGS additional_table_filters = {'E' : 'id = 1'};
-- twin: the all-lower-case schema with the setting off keeps the filter.
CREATE TABLE tbmixed_l (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO tbmixed_l VALUES (1), (2), (3);
SELECT id FROM tbmixed_l ORDER BY id SETTINGS additional_table_filters = {'tbmixed_l' : 'id = 1'}, enable_case_insensitive_syntax = 0;
SELECT id FROM tbmixed_l AS e ORDER BY id SETTINGS additional_table_filters = {'e' : 'id = 1'}, enable_case_insensitive_syntax = 0;

SELECT '-- Distributed / remote over a mixed-case table';
-- A shard / replica query is read as written: the initiator resolves the names and the real ones reach the
-- shard, so both an explicit mixed-case column list and `SELECT *` read correctly. `prefer_localhost_replica = 0`
-- forces real remote execution; `SELECT *` keeps the real column case in the header.
CREATE TABLE t_dist AS t_base ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_base);
SELECT id, username FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT * FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY Id SETTINGS prefer_localhost_replica = 0 FORMAT TSVWithNames;
SELECT id, username FROM t_dist ORDER BY id SETTINGS prefer_localhost_replica = 0 FORMAT TSVWithNames;
SELECT * FROM t_dist ORDER BY Id SETTINGS prefer_localhost_replica = 0 FORMAT TSVWithNames;

SELECT '-- a CHECK constraint used by the optimizer is lower-cased';
CREATE TABLE t_chk (id UInt32, Id UInt32, v UInt32, CONSTRAINT c CHECK Id > 10) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_chk VALUES (5, 100, 1);
-- The constraint `Id > 10` is lower-cased to `id > 10`, which is ambiguous between `id` and `Id`, as it is in the query.
SELECT count() FROM t_chk WHERE id > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT count() FROM t_chk WHERE v > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT count() FROM t_chk WHERE id > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1, enable_case_insensitive_syntax = 0;
CREATE TABLE t_chk_mixed (Mixed UInt32, CONSTRAINT c CHECK Mixed > 10) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_chk_mixed VALUES (100);
SELECT count() FROM t_chk_mixed WHERE Mixed > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT count() FROM t_chk_mixed WHERE mixed > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
INSERT INTO t_chk_mixed VALUES (1); -- { serverError VIOLATED_CONSTRAINT }

SELECT '-- a column used by an unfinished mutation cannot be dropped';
CREATE TABLE t_drop (k UInt32, Mixed UInt32, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_drop VALUES (1, 1, 'a');
SYSTEM STOP MERGES t_drop;
ALTER TABLE t_drop UPDATE s = 'x' WHERE Mixed = 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_drop DROP COLUMN Mixed SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_drop;

SELECT '-- view() follows the setting as an argument and is read as written in a stored view';
-- A `view(...)` argument of the running query follows the setting: `X` is lower-cased, so `x` resolves.
SELECT x FROM view(SELECT 1 AS X);

SELECT '-- the value of the setting inside a stored body';
-- A stored body is read as written: the setting is off inside it, so `getSetting` returns `false` there.
CREATE VIEW vs AS SELECT getSetting('enable_case_insensitive_syntax') AS v;
SELECT getSetting('enable_case_insensitive_syntax'), (SELECT v FROM vs);

DROP TABLE t_chk;
DROP TABLE t_chk_mixed;
DROP TABLE t_drop;
DROP TABLE t_as;
DROP VIEW v_ci;
DROP TABLE mv_ci;
DROP TABLE mv_src;
DROP TABLE t_base;
DROP TABLE t_def;
DROP TABLE t_mut;
DROP TABLE t_ins;
DROP TABLE t_dist;
DROP TABLE t_rp;
DROP TABLE TbMixed;
DROP TABLE tbmixed_l;
DROP VIEW vs;
