-- Database and table name resolution with enable_case_insensitive_identifiers.
-- Columns here are lower-case only (the column fallback does not exist yet).

SET enable_case_insensitive_identifiers = 1;

DROP TABLE IF EXISTS MixedCase;
DROP TABLE IF EXISTS lower;
DROP TABLE IF EXISTS foo;
DROP TABLE IF EXISTS Foo;
DROP TABLE IF EXISTS Bar;
DROP TABLE IF EXISTS BAR;
DROP VIEW IF EXISTS v_mixed;
DROP TABLE IF EXISTS dist_mixed;
DROP TABLE IF EXISTS MixedJoin;

CREATE TABLE MixedCase (id UInt64) ENGINE = Memory;
INSERT INTO MixedCase VALUES (1), (2), (3);

-- A mixed-case table resolves written in any case.
SELECT 'lower', count() FROM mixedcase;
SELECT 'upper', count() FROM MIXEDCASE;
SELECT 'exact', count() FROM MixedCase;

-- A lower-case table resolves when written upper-case.
CREATE TABLE lower (id UInt64) ENGINE = Memory;
INSERT INTO lower VALUES (10);
SELECT 'lower_table', id FROM LOWER;

-- Precedence: the exact (lower-cased) name wins over mixed-case siblings.
CREATE TABLE foo (id UInt64) ENGINE = Memory;
INSERT INTO foo VALUES (100);
CREATE TABLE Foo (id UInt64) ENGINE = Memory;
INSERT INTO Foo VALUES (200);
SELECT 'precedence', id FROM FOO;

-- Ambiguity: two tables differ only in case and neither is the exact (lower-cased) name.
CREATE TABLE Bar (id UInt64) ENGINE = Memory;
CREATE TABLE BAR (id UInt64) ENGINE = Memory;
SELECT count() FROM bar; -- { serverError AMBIGUOUS_IDENTIFIER }

-- information_schema resolves in both cases (exact path after lower-casing).
SELECT 'info_schema', (SELECT count() > 0 FROM INFORMATION_SCHEMA.TABLES), (SELECT count() > 0 FROM information_schema.tables);

-- A session temporary table resolves case-insensitively.
CREATE TEMPORARY TABLE TempTab (x UInt64);
INSERT INTO TempTab VALUES (7);
SELECT 'temp', x FROM temptab;

-- A view whose definition names a mixed-case table resolves with the setting on.
CREATE VIEW v_mixed AS SELECT count() AS c FROM MixedCase;
SELECT 'view', c FROM V_MIXED;

-- A Distributed table over a mixed-case local table: the shard receives the real name.
CREATE TABLE dist_mixed (id UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), MixedCase);
SELECT 'distributed', count() FROM DIST_MIXED;

-- joinGet resolves a mixed-case StorageJoin named by an identifier in another case (the real name is passed on).
-- The string-literal first argument is read as written (a string is not an identifier), so it is case-sensitive.
CREATE TABLE MixedJoin (k UInt64, v String) ENGINE = Join(ANY, LEFT, k);
INSERT INTO MixedJoin VALUES (1, 'one');
SELECT 'joinget_ident', joinGet(mixedjoin, 'v', toUInt64(1));
SELECT 'joinget_ident_upper', joinGet(MIXEDJOIN, 'v', toUInt64(1));
SELECT 'joinget_string_real', joinGet('MixedJoin', 'v', toUInt64(1));
SELECT joinGet('mixedjoin', 'v', toUInt64(1)); -- { serverError UNKNOWN_TABLE }

-- The exception code of a genuinely missing database or table is the same as with the setting off.
SELECT count() FROM no_such_db_06313.t; -- { serverError UNKNOWN_DATABASE }
SELECT count() FROM MixedCaseNoDb_06313.t; -- { serverError UNKNOWN_DATABASE }
SELECT count() FROM no_such_table_06313; -- { serverError UNKNOWN_TABLE }

-- With the setting off every case mismatch is unknown; only the exact name resolves, with the same codes.
SET enable_case_insensitive_identifiers = 0;
SELECT count() FROM mixedcase; -- { serverError UNKNOWN_TABLE }
SELECT id FROM LOWER; -- { serverError UNKNOWN_TABLE }
SELECT joinGet(mixedjoin, 'v', toUInt64(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM no_such_db_06313.t; -- { serverError UNKNOWN_DATABASE }
SELECT count() FROM no_such_table_06313; -- { serverError UNKNOWN_TABLE }
SELECT 'off_exact', id FROM lower;

DROP VIEW v_mixed;
DROP TABLE dist_mixed;
DROP TABLE MixedJoin;
DROP TABLE MixedCase;
DROP TABLE lower;
DROP TABLE foo;
DROP TABLE Foo;
DROP TABLE Bar;
DROP TABLE BAR;
