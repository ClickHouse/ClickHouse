-- `IF NOT EXISTS` with a taken name still validates the declaration, as `ALTER TABLE ... ADD PROJECTION IF NOT EXISTS` does

CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE r (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
ALTER TABLE r ADD PROJECTION p (SELECT a ORDER BY b);
CREATE HYPOTHETICAL PROJECTION p ON t (SELECT a ORDER BY b);

SELECT '-- an invalid declaration is rejected by both statements';
ALTER TABLE r ADD PROJECTION IF NOT EXISTS p (SELECT nope ORDER BY b); -- { serverError UNKNOWN_IDENTIFIER }
CREATE HYPOTHETICAL PROJECTION IF NOT EXISTS p ON t (SELECT nope ORDER BY b); -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- a valid one changes nothing';
ALTER TABLE r ADD PROJECTION IF NOT EXISTS p (SELECT b ORDER BY b);
CREATE HYPOTHETICAL PROJECTION IF NOT EXISTS p ON t (SELECT b ORDER BY b);
SELECT 'real', name, query FROM system.projections WHERE database = currentDatabase() AND table = 'r';
SELECT 'hypothetical', name, query FROM system.hypothetical_projections WHERE database = currentDatabase();

SELECT '-- the name of a real projection: no error, and nothing is stored';
CREATE HYPOTHETICAL PROJECTION IF NOT EXISTS p ON r (SELECT b ORDER BY b);
SELECT count() FROM system.hypothetical_projections WHERE database = currentDatabase() AND table = 'r';
CREATE HYPOTHETICAL PROJECTION p ON r (SELECT b ORDER BY b); -- { serverError ILLEGAL_PROJECTION }

DROP TABLE t, r;
