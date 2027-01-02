-- https://github.com/ClickHouse/ClickHouse/issues/147609
-- The key of a `Set` table has its `MATERIALIZED` columns too, so `IN` takes a value for each of them.

DROP TABLE IF EXISTS set_mat_alias;
DROP TABLE IF EXISTS set_mat;
DROP TABLE IF EXISTS memory_mat;
DROP TABLE IF EXISTS mt;

CREATE TABLE set_mat (x UInt32, y UInt32 MATERIALIZED x + 10) ENGINE = Set;
INSERT INTO set_mat VALUES (1), (2);
CREATE TABLE set_mat_alias ENGINE = Alias('set_mat');

SELECT number FROM numbers(5) WHERE (number, number + 10) IN set_mat ORDER BY number;
SELECT number FROM numbers(5) WHERE (number, number + 10) IN set_mat_alias ORDER BY number;
SELECT count() FROM numbers(5) WHERE (number, number + 11) IN set_mat;

-- `EXPLAIN QUERY TREE` only analyzes the query.
EXPLAIN QUERY TREE SELECT number FROM numbers(5) WHERE number IN set_mat; -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }
EXPLAIN QUERY TREE SELECT number FROM numbers(5) WHERE number IN set_mat_alias; -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }

-- The set of any other table has only the ordinary columns.
CREATE TABLE memory_mat (x UInt32, y UInt32 MATERIALIZED x + 10) ENGINE = Memory;
INSERT INTO memory_mat VALUES (1), (2);
SELECT number FROM numbers(5) WHERE number IN memory_mat ORDER BY number;

CREATE TABLE mt (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO mt VALUES (1), (2), (3);
ALTER TABLE mt DELETE WHERE k IN set_mat SETTINGS mutations_sync = 1; -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'mt';
ALTER TABLE mt DELETE WHERE (k, k + 10) IN set_mat SETTINGS mutations_sync = 1;
SELECT k FROM mt ORDER BY k;

DROP TABLE mt;
DROP TABLE memory_mat;
DROP TABLE set_mat_alias;
DROP TABLE set_mat;
