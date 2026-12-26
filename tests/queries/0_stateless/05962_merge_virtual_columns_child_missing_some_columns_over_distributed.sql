-- A `Distributed` child of a `Merge` table read at `FetchColumns` names its columns by the column
-- identifiers of its own planner (`__table1.x`). When the child lacks another requested column, its
-- header is narrower than the common one, so the columns it has must be matched by their requested
-- names - and not filled with the default value of their type.

DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS child;

CREATE TABLE child (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO child VALUES (3), (4);
CREATE TABLE dist AS child ENGINE = Distributed(test_shard_localhost, currentDatabase(), child);

CREATE TABLE m (x UInt8, y UInt16) ENGINE = Merge(currentDatabase(), '^dist$');

SET prefer_localhost_replica = 0;

SELECT 'ARRAY JOIN';
SELECT _table, x, y FROM m ARRAY JOIN [1] AS one ORDER BY x;

SELECT 'JOIN';
SELECT _table, x, y, r.n FROM m JOIN (SELECT 3 AS n UNION ALL SELECT 4) AS r ON m.x = r.n ORDER BY x;

DROP TABLE m;

-- A type differing from the child's forces `FetchColumns` without any join.
CREATE TABLE m (x String, y UInt16) ENGINE = Merge(currentDatabase(), '^dist$');

SELECT 'type conversion';
SELECT _table, x, y FROM m ORDER BY x;

DROP TABLE m;
DROP TABLE dist;
DROP TABLE child;
