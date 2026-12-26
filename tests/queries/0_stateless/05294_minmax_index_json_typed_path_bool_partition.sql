-- Tags: no-replicated-database
-- Tag no-replicated-database: hypothetical indexes are session-scoped and not replicated.
-- The part-level min-max index of a partition key and a hypothetical min-max index over a JSON column with
-- a declared Bool path return the same rows as a full scan.

-- Statistics materialized on INSERT prune the EXPLAIN WHATIF baseline; it is randomized.
SET use_statistics_for_part_pruning = 0, materialize_statistics_on_insert = 0;

-- The partition key reads the whole j, so j also gets a part-level min-max index, which ATTACH reads back from disk.
CREATE TABLE p_bool (id UInt64, j JSON(a Bool)) ENGINE = MergeTree PARTITION BY (intDiv(id, 4), length(toString(j))) ORDER BY id;
INSERT INTO p_bool VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
INSERT INTO p_bool VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
CREATE TABLE p_dynamic (id UInt64, j JSON) ENGINE = MergeTree PARTITION BY (intDiv(id, 4), length(toString(j))) ORDER BY id;
INSERT INTO p_dynamic VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
INSERT INTO p_dynamic VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
CREATE TABLE p_simple_aggregate (id UInt64, j JSON(a SimpleAggregateFunction(any, Bool))) ENGINE = MergeTree PARTITION BY (intDiv(id, 4), length(toString(j))) ORDER BY id;
INSERT INTO p_simple_aggregate VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
INSERT INTO p_simple_aggregate VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
SELECT 'partition fresh =', count(), sum(id) FROM p_bool WHERE j = '{"a": false}';
DETACH TABLE p_bool;
ATTACH TABLE p_bool;
DETACH TABLE p_dynamic;
ATTACH TABLE p_dynamic;
DETACH TABLE p_simple_aggregate;
ATTACH TABLE p_simple_aggregate;
SELECT 'partition reloaded =', count(), sum(id) FROM p_bool WHERE j = '{"a": false}';
SELECT 'partition reloaded <=', count(), sum(id) FROM p_bool WHERE j <= '{"a": false}';
SELECT 'partition reloaded >=', count(), sum(id) FROM p_bool WHERE j >= '{"a": false}';
SELECT 'partition reloaded no pruning', count(), sum(id) FROM p_bool WHERE j <= '{"a": false}' SETTINGS use_partition_pruning = 0;
SELECT 'partition dynamic reloaded <=', count(), sum(id) FROM p_dynamic WHERE j <= '{"a": false}';
SELECT 'partition dynamic reloaded >=', count(), sum(id) FROM p_dynamic WHERE j >= '{"a": false}';
SELECT 'partition simple aggregate function reloaded <=', count(), sum(id) FROM p_simple_aggregate WHERE j <= '{"a": false}';
SELECT 'partition prunes', count() > 0 FROM (EXPLAIN indexes = 1, actions = 0 SELECT sum(id) FROM p_bool WHERE j <= '{"a": false}') WHERE explain LIKE '%Parts: 1/2%';

-- A part read back from disk merged with a new part: the merged range is written to disk.
CREATE TABLE p_merge (id UInt64, j JSON(a Bool)) ENGINE = MergeTree PARTITION BY length(toString(j)) > 0 ORDER BY id;
INSERT INTO p_merge VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
DETACH TABLE p_merge;
ATTACH TABLE p_merge;
INSERT INTO p_merge VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
OPTIMIZE TABLE p_merge FINAL;
SELECT 'partition merged parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'p_merge' AND active;
SELECT 'partition merged =', count(), sum(id) FROM p_merge WHERE j = '{"a": false}';
DETACH TABLE p_merge;
ATTACH TABLE p_merge;
SELECT 'partition merged reloaded =', count(), sum(id) FROM p_merge WHERE j = '{"a": false}';

-- EXPLAIN WHATIF evaluates a hypothetical index built in memory, never written to disk.
CREATE TABLE w_dynamic (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 3, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO w_dynamic VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
INSERT INTO w_dynamic VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
CREATE TABLE w_bool (id UInt64, j JSON(a Bool)) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 3, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO w_bool VALUES (1, '{"a": false}'), (2, '{"a": false}'), (3, '{"a": false}');
INSERT INTO w_bool VALUES (4, '{"a": true}'), (5, '{"a": true}'), (6, '{"a": true}');
CREATE HYPOTHETICAL INDEX h ON w_dynamic (j) TYPE minmax GRANULARITY 1;
CREATE HYPOTHETICAL INDEX h ON w_bool (j) TYPE minmax GRANULARITY 1;
SELECT 'whatif dynamic', trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM w_dynamic WHERE j <= '{"a": false}') WHERE explain LIKE '%skip_ratio%';
SELECT 'whatif dynamic typed constant', count() FROM (EXPLAIN WHATIF SELECT * FROM w_dynamic WHERE j = '{"a": false}'::JSON(a Bool)) WHERE explain LIKE '%skip_ratio%';
SELECT 'whatif bool', trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM w_bool WHERE j <= '{"a": false}') WHERE explain LIKE '%skip_ratio%';

DROP TABLE p_bool, p_dynamic, p_simple_aggregate, p_merge, w_dynamic, w_bool;
