-- Text expanded into a running query under `enable_case_insensitive_identifiers` (ALIAS columns, row policy filters,
-- CHECK constraints used by the optimizer) is lower-cased and resolves through the case-insensitive fallback, including
-- a subquery inside the expanded text. DDL, mutations and view output names stay as written.
-- SQL UDF bodies are covered in the `.sh` companion test because UDF names are global objects.

DROP TABLE IF EXISTS MixedT;
DROP TABLE IF EXISTS u;
DROP TABLE IF EXISTS al;
DROP TABLE IF EXISTS rp;
DROP TABLE IF EXISTS Allowed;
DROP TABLE IF EXISTS d;
DROP TABLE IF EXISTS m;
DROP VIEW IF EXISTS v;

SET enable_case_insensitive_identifiers = 1;

SELECT '-- a CHECK constraint used by the optimizer is lower-cased (C2)';
CREATE TABLE u (Mixed UInt32, CONSTRAINT c CHECK Mixed > 10) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO u VALUES (100);
SELECT count() FROM u WHERE mixed > 10 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

SELECT '-- an ALIAS column and a row policy over a mixed-case column, queried in lower case';
CREATE TABLE al (Mixed UInt32, Dbl UInt32 ALIAS Mixed * 2) ENGINE = Memory;
INSERT INTO al (Mixed) VALUES (5);
SELECT dbl FROM al;
CREATE ROW POLICY 06320_pol ON al USING Mixed = 5 AS permissive TO ALL;
SELECT mixed FROM al;
DROP ROW POLICY 06320_pol ON al;

SELECT '-- a row policy whose filter has a subquery over a mixed-case table resolves through the fallback (I2)';
CREATE TABLE rp (Mixed UInt32) ENGINE = Memory;
INSERT INTO rp VALUES (5), (7);
CREATE TABLE Allowed (Id UInt32) ENGINE = Memory;
INSERT INTO Allowed VALUES (5);
CREATE ROW POLICY 06320_sub ON rp USING Mixed IN (SELECT Id FROM Allowed) AS permissive TO ALL;
SELECT mixed FROM rp ORDER BY mixed;
DROP ROW POLICY 06320_sub ON rp;

SELECT '-- Review Focus 4: a stored DEFAULT is read as written even over a colliding table';
CREATE TABLE d (id UInt32, Id UInt32, c UInt32 DEFAULT Id + 1) ENGINE = Memory;
INSERT INTO d (id, Id) VALUES (1, 10);
SELECT c FROM d;

SELECT '-- DROP COLUMN under an unfinished mutation still fails (I1)';
CREATE TABLE m (k UInt32, Mixed UInt32, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO m VALUES (1, 1, 'a');
SYSTEM STOP MERGES m;
ALTER TABLE m UPDATE s = 'x' WHERE Mixed = 1 SETTINGS mutations_sync = 0;
ALTER TABLE m DROP COLUMN Mixed SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }

SELECT '-- decision D: ALTER stays case-sensitive';
ALTER TABLE m UPDATE s = 'y' WHERE mixed = 1; -- { serverError UNKNOWN_IDENTIFIER }
SYSTEM START MERGES m;

SELECT '-- decision E: a view keeps its output column names as written';
CREATE TABLE MixedT (Id UInt32) ENGINE = Memory;
INSERT INTO MixedT VALUES (3);
CREATE VIEW v AS SELECT Id AS X FROM MixedT;
SELECT x FROM v;

DROP VIEW v;
DROP TABLE m;
DROP TABLE d;
DROP TABLE Allowed;
DROP TABLE rp;
DROP TABLE al;
DROP TABLE u;
DROP TABLE MixedT;
