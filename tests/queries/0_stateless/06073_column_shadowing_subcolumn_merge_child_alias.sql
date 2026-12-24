-- The columns that a child of a `Merge` table reads for its own `ALIAS` columns or row policy are columns of the child,
-- even if the `Merge` table has a column with the same name. A column of the `Merge` table that the child resolves
-- only to a subcolumn of another column, also of an `ALIAS` column, is filled from its default.

DROP TABLE IF EXISTS m_child_alias;
DROP TABLE IF EXISTS b_child_alias;
DROP TABLE IF EXISTS m_alias_parent;
DROP TABLE IF EXISTS b_alias_parent;
DROP TABLE IF EXISTS m_policy;
DROP TABLE IF EXISTS b_policy;

CREATE TABLE b_child_alias (id UInt8, a Array(UInt64), z UInt64 ALIAS a.size0) ENGINE = Memory;
INSERT INTO b_child_alias (id, a) VALUES (1, [1, 2]);
CREATE TABLE m_child_alias (id UInt8, a Array(UInt64), `a.size0` UInt64, z UInt64)
ENGINE = Merge(currentDatabase(), '^b_child_alias$');

SELECT 'child alias';
SELECT z FROM m_child_alias;
SELECT z, `a.size0`, a FROM m_child_alias;
SELECT `a.size0`, z FROM m_child_alias;
SELECT `a.size0` FROM m_child_alias;

CREATE TABLE b_alias_parent (id UInt8, a Array(UInt64) ALIAS [1, 2]) ENGINE = Memory;
INSERT INTO b_alias_parent (id) VALUES (1);
CREATE TABLE m_alias_parent (id UInt8, a Array(UInt64), `a.size0` UInt64)
ENGINE = Merge(currentDatabase(), '^b_alias_parent$');

SELECT 'subcolumn of child alias';
SELECT id, `a.size0` FROM m_alias_parent;
SELECT id, `a.size0`, a FROM m_alias_parent;

CREATE TABLE b_policy (id UInt8, a Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO b_policy VALUES (1, [1, 2]), (2, [3]);
CREATE TABLE m_policy (id UInt8, a Array(UInt64), `a.size0` UInt64)
ENGINE = Merge(currentDatabase(), '^b_policy$');

DROP ROW POLICY IF EXISTS 06073_policy ON b_policy;
CREATE ROW POLICY 06073_policy ON b_policy USING a.size0 = 2 TO ALL;

SELECT 'child row policy';
SELECT id FROM m_policy;
SELECT id, `a.size0` FROM m_policy;

DROP ROW POLICY 06073_policy ON b_policy;

DROP TABLE m_child_alias;
DROP TABLE b_child_alias;
DROP TABLE m_alias_parent;
DROP TABLE b_alias_parent;
DROP TABLE m_policy;
DROP TABLE b_policy;
