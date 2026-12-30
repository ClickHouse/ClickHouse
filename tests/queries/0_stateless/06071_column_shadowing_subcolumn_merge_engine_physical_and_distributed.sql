-- A name that a child of a `Merge` table resolves to a subcolumn of another column than the `Merge` table does is
-- missing in the child: the `Merge` table takes the default for it.

DROP TABLE IF EXISTS t_merge_physical;
DROP TABLE IF EXISTS t_merge_physical_base;
DROP TABLE IF EXISTS t_merge_distributed;
DROP TABLE IF EXISTS t_merge_distributed_child;
DROP TABLE IF EXISTS t_merge_distributed_base;

-- `a.size0` is a column of the `Merge` table, not the sizes of `a` of the child.
CREATE TABLE t_merge_physical_base (a Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_merge_physical_base VALUES ([1, 2]), ([3]);
CREATE TABLE t_merge_physical (a Array(UInt64), `a.size0` UInt64)
    ENGINE = Merge(currentDatabase(), '^t_merge_physical_base$');
SELECT a, `a.size0` FROM t_merge_physical ORDER BY a;
SELECT sum(`a.size0`) FROM t_merge_physical;

-- A `Distributed` child runs the query itself: `a.x.y` is the element of the `Tuple` column `a.x` of the `Merge` table,
-- not the path `x.y` of the `JSON` column `a` of the child.
CREATE TABLE t_merge_distributed_base (id UInt8, a JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_merge_distributed_base VALUES (1, '{"x":{"y":5}}');
CREATE TABLE t_merge_distributed_child AS t_merge_distributed_base
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_merge_distributed_base);
CREATE TABLE t_merge_distributed (id UInt8, a JSON, `a.x` Tuple(y UInt64))
    ENGINE = Merge(currentDatabase(), '^t_merge_distributed_child$');
SELECT id, `a.x.y` FROM t_merge_distributed;
SELECT sum(toUInt64(`a.x.y`)) FROM t_merge_distributed;
SELECT id FROM t_merge_distributed WHERE toUInt64(`a.x.y`) = 0;

DROP TABLE t_merge_physical;
DROP TABLE t_merge_physical_base;
DROP TABLE t_merge_distributed;
DROP TABLE t_merge_distributed_child;
DROP TABLE t_merge_distributed_base;
