-- Tags: zookeeper, no-replicated-database, no-ordinary-database, no-shared-merge-tree
-- no-replicated-database, no-ordinary-database, no-shared-merge-tree: `ATTACH ... AS REPLICATED` needs a MergeTree table in an Atomic database.
-- https://github.com/ClickHouse/ClickHouse/pull/142860

-- After `ALTER` changes the function through a plain type, the unmerged part keeps `SimpleAggregateFunction(sum, UInt64)`.
-- `ATTACH PARTITION` from `detached` refuses it, `SYSTEM RESTORE REPLICA` attaches it with the other active parts of the table.

CREATE TABLE t (k UInt64, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 10);
ALTER TABLE t MODIFY COLUMN s UInt64;
ALTER TABLE t MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't' AND active AND column = 's';

ALTER TABLE t DETACH PARTITION tuple();
ALTER TABLE t ATTACH PARTITION tuple(); -- { serverError INCOMPATIBLE_COLUMNS }
-- A plain type on one side is allowed, so the part attaches through it.
ALTER TABLE t MODIFY COLUMN s UInt64;
ALTER TABLE t ATTACH PARTITION tuple();
ALTER TABLE t MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
SELECT k, s FROM t;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't' AND active AND column = 's';

DETACH TABLE t;
ATTACH TABLE t AS REPLICATED;
SYSTEM STOP MERGES t;
SYSTEM RESTORE REPLICA t;
SELECT k, s FROM t;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't' AND startsWith(name, 'all_');

DROP TABLE t;
