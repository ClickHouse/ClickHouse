-- Tags: zookeeper, no-fasttest, no-ordinary-database
-- Tag zookeeper: system.zookeeper exists only when a Keeper cluster is configured.
-- Tag no-fasttest: the fast test runs no Keeper.
-- Tag no-ordinary-database: a KeeperMap table needs a database that gives its tables a UUID.

-- Expected behaviour, docs/reference/system-tables/zookeeper.mdx: a read of system.zookeeper must
-- carry a `path =` or a `path IN` condition, and that condition names the node whose children are
-- returned. With allow_unrestricted_reads_from_keeper a `path LIKE` pattern is read as a condition
-- on the path too, with the escaping rules of `like`
-- (docs/reference/sql-reference/functions/string-search-functions.md).
-- Every condition of another shape must stay an ordinary WHERE filter: it may remove rows, but it
-- must not change the set of nodes that is read, so each query below returns the children of the
-- one node it names.

DROP TABLE IF EXISTS t_05899 SYNC;
DROP TABLE IF EXISTS paths_05899 SYNC;

-- The fixture is a KeeperMap table: its path carries the test database, so parallel runs cannot
-- see each other, and it has exactly the two children `data` and `metadata`.
CREATE TABLE t_05899 (k String, v UInt64)
ENGINE = KeeperMap('/' || currentDatabase() || '/05899') PRIMARY KEY k;

CREATE TABLE paths_05899 (p String) ENGINE = Set;
INSERT INTO paths_05899 SELECT '/test_keeper_map/' || currentDatabase() || '/05899';

-- The node set every query below must return, read with the documented condition.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'equals', arraySort(groupArray(name)) FROM system.zookeeper WHERE path = p;

-- The constant may stand on the left of the equality.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'constant on the left', arraySort(groupArray(name)) FROM system.zookeeper WHERE p = path;

-- `path IN <Set table>` is not one of the documented forms: a Set table keeps only the hash table
-- of its elements, which cannot be read back as a list of paths. The path comes from the equality,
-- and the IN removes no row because the set holds that path.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'IN a Set table', arraySort(groupArray(name)) FROM system.zookeeper
WHERE path = p AND path IN paths_05899;

-- A LIKE whose left side is not the `path` column is a filter on the rows, not a condition on the
-- path, so the node that is read stays the one the equality names and both its children come back.
-- The pattern is the escaped path followed by `_%`, that is exactly the shape a prefix condition on
-- `path` naming this node would have: were the left side not checked, the node would be listed
-- through its parent too, and such a listing also returns the node itself, as a row with the name
-- `05899` and the prefix as its `path`. This pattern and the equality both keep that row, so the
-- row set below is three names as soon as the path is read as a prefix.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'LIKE on another expression', arraySort(groupArray(name)) FROM system.zookeeper
WHERE path = p
  AND (path || '/' || name) LIKE '/test\\_keeper\\_map/' || replaceAll(currentDatabase(), '_', '\\_') || '/05899_%'
SETTINGS allow_unrestricted_reads_from_keeper = 1;

-- A pattern that is not a constant cannot name a path either; `%` then removes no row.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'pattern not a constant', arraySort(groupArray(name)) FROM system.zookeeper
WHERE path = p AND path LIKE materialize('%')
SETTINGS allow_unrestricted_reads_from_keeper = 1;

-- A pattern that is NULL is not a String and names no path either. The path still comes from the
-- equality, and `LIKE NULL` is NULL for every row, so the WHERE keeps none of them.
WITH '/test_keeper_map/' || currentDatabase() || '/05899' AS p
SELECT 'pattern is NULL', arraySort(groupArray(name)) FROM system.zookeeper
WHERE path = p AND path LIKE NULL
SETTINGS allow_unrestricted_reads_from_keeper = 1;

-- A pattern with every metasymbol escaped has no metasymbol left, so it names one exact path and
-- returns the same children as `path =` does. The `_` of `test_keeper_map` and those of the
-- database name are escaped; an unescaped `_` matches any byte and would read a prefix instead.
WITH '/test\\_keeper\\_map/' || replaceAll(currentDatabase(), '_', '\\_') || '/05899' AS q
SELECT 'escaped pattern', arraySort(groupArray(name)) FROM system.zookeeper WHERE path LIKE q
SETTINGS allow_unrestricted_reads_from_keeper = 1;

DROP TABLE paths_05899 SYNC;
DROP TABLE t_05899 SYNC;

-- Dropping the table removes the nodes again, so the test leaves none behind.
SELECT 'nothing left', count() FROM system.zookeeper
WHERE path = '/test_keeper_map/' || currentDatabase();
