-- The `Merge` table gives `a.x.y` as the element `y` of its column `a.x`. The child has `a.x` as an `ALIAS` column,
-- whose subcolumns `ColumnsDescription` does not register, so the child alone would resolve `a.x.y` to the path `x.y`
-- of its `JSON` column `a`. The subcolumn is extracted from the `ALIAS` column of the child, whether the query selects
-- `a.x` as well or not, also through a `Distributed` child, which evaluates the query itself.

DROP TABLE IF EXISTS m_alias_owner;
DROP TABLE IF EXISTS d_alias_owner;
DROP TABLE IF EXISTS b_alias_owner;

CREATE TABLE b_alias_owner (a JSON, `a.x` Tuple(y UInt64) ALIAS tuple(8)) ENGINE = Memory;
INSERT INTO b_alias_owner (a) VALUES ('{"x":{"y":5}}');
CREATE TABLE m_alias_owner (a JSON, `a.x` Tuple(y UInt64)) ENGINE = Merge(currentDatabase(), '^b_alias_owner$');

SELECT `a.x`, `a.x.y` FROM m_alias_owner;
SELECT `a.x.y` FROM m_alias_owner;
SELECT `a.x.y`, `a.x` FROM m_alias_owner;
SELECT `a.x.y` FROM m_alias_owner WHERE `a.x.y` = 8;
SELECT a, `a.x.y` FROM m_alias_owner;

DROP TABLE m_alias_owner;

SELECT 'Distributed';
DROP TABLE IF EXISTS d_alias_owner;
CREATE TABLE d_alias_owner (a JSON, `a.x` Tuple(y UInt64) ALIAS tuple(8))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), b_alias_owner);
CREATE TABLE m_alias_owner (a JSON, `a.x` Tuple(y UInt64)) ENGINE = Merge(currentDatabase(), '^d_alias_owner$');

SELECT `a.x`, `a.x.y` FROM m_alias_owner;
SELECT `a.x.y` FROM m_alias_owner;
SELECT `a.x.y`, `a.x` FROM m_alias_owner;
SELECT `a.x.y` FROM m_alias_owner WHERE `a.x.y` = 8;
SELECT a, `a.x.y` FROM m_alias_owner;

DROP TABLE m_alias_owner;
DROP TABLE d_alias_owner;
DROP TABLE b_alias_owner;
