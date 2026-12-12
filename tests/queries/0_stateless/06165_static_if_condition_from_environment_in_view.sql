-- The condition of `staticIf` can be calculated by a function that reads the environment of the query,
-- such as `hasColumnInTable` or `currentDatabase`, also in the query of a view or of `CREATE TABLE ... AS SELECT`,
-- like the condition of `if`. The structure is the type of the expression that is chosen when the query is analyzed.

DROP TABLE IF EXISTS static_if_environment;
DROP TABLE IF EXISTS static_if_environment_copy;
DROP VIEW IF EXISTS static_if_environment_view;
CREATE TABLE static_if_environment (x UInt64) ENGINE = Memory;
INSERT INTO static_if_environment VALUES (1000);

SELECT '-- A view';
CREATE VIEW static_if_environment_view AS SELECT
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'x'), x, 'text') AS a,
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'y'), y, 'text') AS b,
    staticIf(currentDatabase() = '', nonexistent, toUInt16(x)) AS c
FROM static_if_environment;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_environment_view' ORDER BY position;
SELECT * FROM static_if_environment_view;

SELECT '-- A table created from a query';
CREATE TABLE static_if_environment_copy ENGINE = Memory AS SELECT
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'x'), x, 'text') AS a,
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'y'), y, 'text') AS b,
    staticIf(currentDatabase() = '', nonexistent, toUInt16(x)) AS c
FROM static_if_environment;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'static_if_environment_copy' ORDER BY position;
SELECT * FROM static_if_environment_copy;

SELECT '-- The table function';
SELECT a, toTypeName(a), b, toTypeName(b) FROM view(SELECT
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'x'), x, 'text') AS a,
    staticIf(hasColumnInTable(currentDatabase(), 'static_if_environment', 'y'), y, 'text') AS b
FROM static_if_environment);

DROP VIEW static_if_environment_view;
DROP TABLE static_if_environment_copy;
DROP TABLE static_if_environment;
