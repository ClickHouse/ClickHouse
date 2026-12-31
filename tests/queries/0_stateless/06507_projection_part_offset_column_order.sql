-- A normal projection that stores `_part_offset` must give the columns in the order of the read that it replaces.
SET optimize_use_projections = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS partial;
DROP TABLE IF EXISTS res;

CREATE TABLE t (i Int32, j Int32, PROJECTION p (SELECT *, _part_offset ORDER BY j))
ENGINE = MergeTree ORDER BY i SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t SELECT 100 + number, 10 - number FROM numbers(5);
CREATE TABLE m AS t ENGINE = Merge(currentDatabase(), '^t$');

SELECT 'merge()';
SELECT _part_offset, _part FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT _part, _part_offset FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT _part, _part_offset, i FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT i, _part_offset FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT _part_starting_offset, _part, _part_offset FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT _part_starting_offset + _part_offset FROM merge(currentDatabase(), '^t$') WHERE j = 9;
SELECT count() > 0 FROM (EXPLAIN SELECT _part, _part_offset FROM merge(currentDatabase(), '^t$') WHERE j = 9) WHERE explain LIKE '%\_parent\_part\_offset%';

SELECT 'Merge';
SELECT _part_offset, _part FROM m WHERE j = 9;
SELECT _part, _part_offset FROM m WHERE j = 9;
SELECT _part, _part_offset, i FROM m WHERE j = 9;
SELECT i, _part_offset FROM m WHERE j = 9;
SELECT _part_starting_offset, _part, _part_offset FROM m WHERE j = 9;
SELECT _part_starting_offset + _part_offset FROM m WHERE j = 9;
SELECT count() > 0 FROM (EXPLAIN SELECT _part, _part_offset FROM m WHERE j = 9) WHERE explain LIKE '%\_parent\_part\_offset%';

SELECT 'PREWHERE';
SELECT _part, _part_offset FROM t PREWHERE j = 9 SETTINGS force_optimize_projection = 1;
SELECT i, _part_offset FROM t PREWHERE j = 9 SETTINGS force_optimize_projection = 1;

-- Nothing may stand above these reads, not even a sort, so the rows are inserted and sorted later.
CREATE TABLE res (part String, i Int32, part_offset UInt64) ENGINE = Memory;

SELECT 'no filter';
INSERT INTO res SELECT _part, i, _part_offset FROM t SETTINGS force_optimize_projection = 1;
SELECT * FROM res ORDER BY i;
TRUNCATE TABLE res;

SELECT 'some parts have no projection';
CREATE TABLE partial (i Int32, j Int32)
ENGINE = MergeTree ORDER BY i SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO partial SELECT 200 + number, number FROM numbers(5);
ALTER TABLE partial ADD PROJECTION p (SELECT *, _part_offset ORDER BY j);
INSERT INTO partial SELECT 100 + number, 10 - number FROM numbers(5);
INSERT INTO res SELECT _part, i, _part_offset FROM partial PREWHERE j IN (2, 9) SETTINGS force_optimize_projection = 1;
SELECT * FROM res ORDER BY i;

DROP TABLE m;
DROP TABLE t;
DROP TABLE partial;
DROP TABLE res;
