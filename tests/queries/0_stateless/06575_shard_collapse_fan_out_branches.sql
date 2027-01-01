-- Tags: distributed
-- Tag distributed: the shard-collapse fan-out only runs for a read of two or more shards,
-- which the second part of this test makes with a Distributed table over two local shards.

-- `buildShardCollapseFanOut` (src/Storages/buildQueryTreeForShard.h:85) rebuilds the ALIAS
-- columns that a shard collapsed into one before it answered. Two of its guards had no test:
--   * a child read whose whole column list is dropped again leaves a zero-column header. Such a
--     header carries no expression to map from, so the mapping declines and the caller falls back
--     to its own reconciliation (src/Storages/StorageMerge.cpp:3380).
--   * two expected columns computed from expressions whose bodies read the same shard column:
--     the first body aliases that column under the name its own leaves use, the second finds it
--     already aliased and does not alias it twice.
-- The `Merge` column resolution the first part relies on is the one of
-- docs/reference/engines/table-engines/special/merge.mdx: a column a matched table does not have
-- is read as the default value of its type, and a physical column wins over a subcolumn of the
-- same name (see 03763_column_conflicting_with_subcolumn).

DROP TABLE IF EXISTS t_fanout_child;
DROP TABLE IF EXISTS t_fanout_merge;
DROP ROW POLICY IF EXISTS pol_fanout ON t_fanout_child;

SELECT 'zero-column child header';

CREATE TABLE t_fanout_child (a Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fanout_child VALUES ([1, 2, 3]);

-- The `Merge` table has `a.size0` as a physical column of its own next to the array `a`; the
-- child has only `a`, and resolves the name `a.size0` as the sizes subcolumn of that array.
CREATE TABLE t_fanout_merge (a Array(UInt8), `a.size0` UInt64)
ENGINE = Merge(currentDatabase(), '^t_fanout_child$');

-- The row policy is what makes the child read `a.size0` at all: it is the policy's own column.
-- Being the sizes subcolumn of `a` for the child and a column of its own for the `Merge` table,
-- it is dropped from the child's stream again once the policy has been applied, which leaves the
-- child with no column while the `Merge` table still expects one.
CREATE ROW POLICY pol_fanout ON t_fanout_child USING `a.size0` > 0 TO ALL;

-- The physical `a.size0` of the `Merge` table is a column no matched table has, so it reads as
-- the default of `UInt64`, while the array it is spelled after keeps its three elements. The row
-- the policy admits is the row that is returned.
SELECT `a.size0` FROM t_fanout_merge;
SELECT a, `a.size0` FROM t_fanout_merge;
-- The same read with the policy gone: the child reads nothing for the policy any more.
DROP ROW POLICY pol_fanout ON t_fanout_child;
SELECT a, `a.size0` FROM t_fanout_merge;

DROP TABLE t_fanout_merge;
DROP TABLE t_fanout_child;

SELECT 'two computed columns over one shard column';

DROP TABLE IF EXISTS t_fanout_loc;
DROP TABLE IF EXISTS t_fanout_dist;

CREATE TABLE t_fanout_loc
(
    a UInt64,
    cat String,
    cur String,
    -- Two `ALIAS` columns over one base column, each with a body that is an expression rather
    -- than a bare reference, so neither is a column the shard emits at a mergeable-state
    -- boundary: both are computed on the initiator from the `cat` the shard does send.
    up String ALIAS upper(cat),
    lo String ALIAS lower(cat)
)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_fanout_loc (a, cat, cur) VALUES (1, 'Ab', 'USD');

CREATE TABLE t_fanout_dist AS t_fanout_loc
ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fanout_loc);

-- A window function stops the read at a mergeable-state boundary, and the subquery makes the
-- shard number its `__tableN` qualifiers independently of the initiator, so the leaf `cat` of
-- both bodies has to be aliased onto the shard's own column before the bodies are rebuilt. The
-- single-node arm below is the oracle: two shards return the same row twice, so each arm returns
-- the values of that row, and a value landing in the wrong column fails even without an error.
SELECT * FROM
(
    SELECT up, lo, cur, row_number() OVER (ORDER BY a) AS rn FROM t_fanout_dist
)
ORDER BY rn;
SELECT * FROM
(
    SELECT up, lo, cur, row_number() OVER (ORDER BY a) AS rn FROM t_fanout_loc
)
ORDER BY rn;

-- One computed column alone keeps the same answer: the second body is what finds the leaf
-- already aliased, and nothing about the first one changes.
SELECT * FROM
(
    SELECT up, cur, row_number() OVER (ORDER BY a) AS rn FROM t_fanout_dist
)
ORDER BY rn;

DROP TABLE t_fanout_dist;
DROP TABLE t_fanout_loc;
