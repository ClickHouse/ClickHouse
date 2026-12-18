-- Global lazy materialization of `ORDER BY ... LIMIT` in a distributed query plan (`distributed_plan_global_lazy_materialization`):
-- a subquery selects the global row indexes `_part_starting_offset + _part_offset` of the result, and is the build side of a
-- broadcast `LEFT SEMI JOIN` with the read of all the columns, which every task prunes with the JOIN runtime filter it builds.
-- Also the starting offsets of the parts of the initiator, which a distributed read of `_part_starting_offset` sends, so that
-- every node numbers the rows like the initiator.
--
-- Every query must return the result of a local read.

DROP TABLE IF EXISTS t_dp_glm;
DROP TABLE IF EXISTS t_dp_glm_final;
DROP TABLE IF EXISTS t_dp_glm_key_name;
DROP TABLE IF EXISTS t_dp_glm_default;
DROP TABLE IF EXISTS t_dp_glm_default_dep;
DROP TABLE IF EXISTS t_dp_glm_mutation;
DROP TABLE IF EXISTS t_dp_glm_conversion;
DROP TABLE IF EXISTS t_dp_glm_clear;
DROP TABLE IF EXISTS t_dp_glm_other;
DROP TABLE IF EXISTS t_dp_glm_projection;
DROP TABLE IF EXISTS t_dp_glm_forced;

CREATE TABLE t_dp_glm (id UInt64, k UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
-- Several parts, so that the starting offsets matter.
SYSTEM STOP MERGES t_dp_glm;
INSERT INTO t_dp_glm SELECT number * 3, (number * 7919) % 1000003, repeat('x', 200) FROM numbers(20000);
INSERT INTO t_dp_glm SELECT number * 3 + 1, (number * 7919 + 13) % 1000003, repeat('y', 200) FROM numbers(20000);
INSERT INTO t_dp_glm SELECT number * 3 + 2, (number * 7919 + 26) % 1000003, repeat('z', 200) FROM numbers(20000);

SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_query_condition_cache = 0;
SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
-- The plan checks count the `PREWHERE` of the reads.
SET optimize_move_to_prewhere = 1;
SET use_skip_indexes_on_data_read = 1;
SET join_runtime_filter_min_probe_rows = 0;
-- The lazy materialization of a read would hide the bytes the second pass saves.
SET query_plan_optimize_lazy_materialization = 0;
SET query_plan_max_limit_for_lazy_materialization = 1000;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_default_reader_bucket_count = 4;
SET distributed_plan_max_rows_to_broadcast = 0;
SET distributed_plan_join_runtime_filters = 0;
SET distributed_plan_global_lazy_materialization = 1;
SET make_distributed_plan = 0;

SELECT '-- results';
SELECT 'local', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10);
SELECT 'distributed', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10)
SETTINGS make_distributed_plan = 1, log_comment = '06004_lazy';
SELECT 'local', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 7 OFFSET 13);
SELECT 'distributed', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 7 OFFSET 13)
SETTINGS make_distributed_plan = 1;
SELECT 'local', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm WHERE id % 3 = 1 ORDER BY k, id LIMIT 5);
SELECT 'distributed', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm WHERE id % 3 = 1 ORDER BY k, id LIMIT 5)
SETTINGS make_distributed_plan = 1;
SELECT 'distributed full_sorting_merge', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm WHERE id % 3 = 1 ORDER BY k, id LIMIT 5)
SETTINGS make_distributed_plan = 1, join_algorithm = 'full_sorting_merge';
SELECT 'plain distributed', count(), sum(cityHash64(id, k, payload)) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10)
SETTINGS make_distributed_plan = 1, distributed_plan_global_lazy_materialization = 0, log_comment = '06004_plain';

SELECT '-- plan';
SELECT countIf(explain LIKE '%JoinLogical (Rows of the global lazy materialization)%'), countIf(explain LIKE '%BroadcastExchange%') > 0
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10 SETTINGS make_distributed_plan = 1);
-- The query does not evaluate `PREWHERE` again: the rows of the subquery passed it.
SELECT countIf(explain LIKE '%Prewhere filter column%')
FROM (EXPLAIN actions = 1 SELECT id, payload FROM t_dp_glm WHERE id % 3 = 1 ORDER BY k, id LIMIT 5 SETTINGS make_distributed_plan = 1);

SELECT '-- not applied';
-- The second pass is lazy only by the JOIN runtime filter, which prunes its granules.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10 SETTINGS make_distributed_plan = 1, enable_join_runtime_filters = 0);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10
    SETTINGS make_distributed_plan = 1, enable_join_runtime_filters_index_analysis = 0);
-- The query would run `arrayJoin` again on the selected rows and return rows the `OFFSET` skipped.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, arrayJoin([k, k + 1000003]) AS x, length(payload) FROM t_dp_glm ORDER BY x, id LIMIT 5 OFFSET 3
    SETTINGS make_distributed_plan = 1);
SELECT 'local', count(), sum(cityHash64(id, x, l)) FROM (SELECT id, arrayJoin([k, k + 1000003]) AS x, length(payload) AS l FROM t_dp_glm ORDER BY x, id LIMIT 5 OFFSET 3);
SELECT 'distributed', count(), sum(cityHash64(id, x, l)) FROM (SELECT id, arrayJoin([k, k + 1000003]) AS x, length(payload) AS l FROM t_dp_glm ORDER BY x, id LIMIT 5 OFFSET 3)
SETTINGS make_distributed_plan = 1;
-- A column has the name of a key of the join.
CREATE TABLE t_dp_glm_key_name (id UInt64, k UInt64, __global_row_index String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256;
INSERT INTO t_dp_glm_key_name SELECT number, (number * 7919) % 1000003, toString(number) FROM numbers(20000);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, __global_row_index FROM t_dp_glm_key_name ORDER BY k, id LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT 'local', count(), sum(cityHash64(id, __global_row_index)) FROM (SELECT id, __global_row_index FROM t_dp_glm_key_name ORDER BY k, id LIMIT 5);
SELECT 'distributed', count(), sum(cityHash64(id, __global_row_index)) FROM (SELECT id, __global_row_index FROM t_dp_glm_key_name ORDER BY k, id LIMIT 5)
SETTINGS make_distributed_plan = 1;
-- `FINAL`.
CREATE TABLE t_dp_glm_final (id UInt64, k UInt64, payload String) ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS index_granularity = 256;
INSERT INTO t_dp_glm_final SELECT number, (number * 7919) % 1000003, toString(number) FROM numbers(20000);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm_final FINAL ORDER BY k, id LIMIT 5 SETTINGS make_distributed_plan = 1);

SELECT '-- default expressions';
-- Parts written before the columns were added evaluate their default expressions when they are read.
CREATE TABLE t_dp_glm_default (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '10Mi';
INSERT INTO t_dp_glm_default SELECT number, (number * 7919) % 1000003 FROM numbers(20000);
ALTER TABLE t_dp_glm_default ADD COLUMN d String DEFAULT repeat(toString(id), 20);
-- With a deterministic default the query evaluates its filters again, so it computes the default only for their rows.
SELECT countIf(explain LIKE '%Prewhere filter column%')
FROM (EXPLAIN actions = 1 SELECT id, d FROM t_dp_glm_default WHERE id % 3 = 1 ORDER BY k, id LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT 'local', count(), sum(cityHash64(id, d)) FROM (SELECT id, d FROM t_dp_glm_default WHERE id % 3 = 1 ORDER BY k, id LIMIT 5);
SELECT 'distributed', count(), sum(cityHash64(id, d)) FROM (SELECT id, d FROM t_dp_glm_default WHERE id % 3 = 1 ORDER BY k, id LIMIT 5)
SETTINGS make_distributed_plan = 1;
-- A default that is not deterministic would give the two reads different values of a row.
ALTER TABLE t_dp_glm_default ADD COLUMN r UInt64 DEFAULT rand();
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, d, r FROM t_dp_glm_default ORDER BY k, id LIMIT 5 SETTINGS make_distributed_plan = 1);
-- A subcolumn takes the default of its column, and a default can refer to a column whose default is not deterministic.
CREATE TABLE t_dp_glm_default_dep (id UInt64, k UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '10Mi';
INSERT INTO t_dp_glm_default_dep SELECT number, (number * 7919) % 1000003, repeat('x', 200) FROM numbers(20000);
ALTER TABLE t_dp_glm_default_dep ADD COLUMN t Tuple(x UInt64) DEFAULT tuple(rand64() % 2);
ALTER TABLE t_dp_glm_default_dep ADD COLUMN r UInt64 DEFAULT rand64() % 2;
ALTER TABLE t_dp_glm_default_dep ADD COLUMN e UInt64 DEFAULT r;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, t.x, payload FROM t_dp_glm_default_dep WHERE t.x = 0 ORDER BY k, id LIMIT 20 SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, e, payload FROM t_dp_glm_default_dep WHERE e = 0 ORDER BY k, id LIMIT 20 SETTINGS make_distributed_plan = 1);
SELECT 'distributed subcolumn', count(), countIf(x != 0) FROM (SELECT id, t.x AS x, payload FROM t_dp_glm_default_dep WHERE t.x = 0 ORDER BY k, id LIMIT 20)
SETTINGS make_distributed_plan = 1;
SELECT 'distributed dependency', count(), countIf(e != 0) FROM (SELECT id, e, payload FROM t_dp_glm_default_dep WHERE e = 0 ORDER BY k, id LIMIT 20)
SETTINGS make_distributed_plan = 1;

SELECT '-- mutations and conversions';
-- A data mutation applied on the fly whose predicate reads a column filled from a non-deterministic default deletes other
-- rows in each read.
CREATE TABLE t_dp_glm_mutation (id UInt64, k UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '10Mi';
INSERT INTO t_dp_glm_mutation SELECT number, (number * 7919) % 1000003, repeat('x', 200) FROM numbers(20000);
SYSTEM STOP MERGES t_dp_glm_mutation;
ALTER TABLE t_dp_glm_mutation ADD COLUMN r UInt64 DEFAULT rand64() % 2;
ALTER TABLE t_dp_glm_mutation DELETE WHERE r = 0 SETTINGS mutations_sync = 0;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm_mutation ORDER BY k, id LIMIT 100 SETTINGS make_distributed_plan = 1, apply_mutations_on_fly = 1);
SELECT 'distributed on the fly', count() FROM (SELECT id, payload FROM t_dp_glm_mutation ORDER BY k, id LIMIT 100)
SETTINGS make_distributed_plan = 1, apply_mutations_on_fly = 1;
-- Not applied on the fly, the mutation does not change the reads.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm_mutation ORDER BY k, id LIMIT 100 SETTINGS make_distributed_plan = 1, apply_mutations_on_fly = 0);
-- A part that has a column with another type converts it, which can throw for a row the filters drop: the query evaluates
-- them again.
CREATE TABLE t_dp_glm_conversion (id UInt64, k UInt64, payload String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dp_glm_conversion VALUES (0, 0, '7'), (1, 1, 'bad'), (2, 2, '7'), (3, 3, 'bad');
SYSTEM STOP MERGES t_dp_glm_conversion;
ALTER TABLE t_dp_glm_conversion MODIFY COLUMN payload UInt64 SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') > 0, countIf(explain LIKE '%Prewhere filter column%')
FROM (EXPLAIN actions = 1 SELECT id, payload FROM t_dp_glm_conversion PREWHERE id % 2 = 0 ORDER BY k LIMIT 1
    SETTINGS make_distributed_plan = 1, apply_mutations_on_fly = 0);
SELECT 'distributed conversion', id, payload FROM t_dp_glm_conversion PREWHERE id % 2 = 0 ORDER BY k LIMIT 1
SETTINGS make_distributed_plan = 1, apply_mutations_on_fly = 0;
-- A pending `CLEAR COLUMN` fills the column from its default in a part that has it, which can throw for a row the filters
-- drop: the query evaluates them again.
CREATE TABLE t_dp_glm_clear (id UInt64, k UInt64, p UInt64 DEFAULT intDiv(1, id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dp_glm_clear (id, k, p) VALUES (0, 0, 9), (1, 1, 9), (2, 2, 9);
SYSTEM STOP MERGES t_dp_glm_clear;
ALTER TABLE t_dp_glm_clear CLEAR COLUMN p SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') > 0, countIf(explain LIKE '%Prewhere filter column%')
FROM (EXPLAIN actions = 1 SELECT id, p FROM t_dp_glm_clear PREWHERE id > 0 ORDER BY k LIMIT 1 SETTINGS make_distributed_plan = 1);
SELECT 'distributed clear column', id, p FROM t_dp_glm_clear PREWHERE id > 0 ORDER BY k LIMIT 1 SETTINGS make_distributed_plan = 1;
-- `LIMIT` and `OFFSET` that overflow their sum are above the limit for lazy materialization.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 18446744073709551615 OFFSET 1 SETTINGS make_distributed_plan = 1);

SELECT '-- join limits';
-- The limits of the user's joins do not apply to the join of the rewrite: `break` would drop rows of the result, and `throw`
-- would fail a query without a join.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT payload FROM t_dp_glm ORDER BY k, id LIMIT 100
    SETTINGS make_distributed_plan = 1, max_rows_in_join = 1, join_overflow_mode = 'break');
SELECT 'local', count(), sum(cityHash64(payload, id)) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 100);
SELECT 'distributed break', count(), sum(cityHash64(payload, id)) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 100)
SETTINGS make_distributed_plan = 1, max_rows_in_join = 1, max_bytes_in_join = 1, join_overflow_mode = 'break';
SELECT 'distributed throw', count(), sum(cityHash64(payload, id)) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 100)
SETTINGS make_distributed_plan = 1, max_rows_in_join = 1, max_bytes_in_join = 1, join_overflow_mode = 'throw';

SELECT '-- joins and IN';
-- A top-K subquery on either side of a join, on both sides, and in `IN` is rewritten on its own.
CREATE TABLE t_dp_glm_other (id UInt64, k UInt64, payload String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_dp_glm_other;
INSERT INTO t_dp_glm_other SELECT number, (number * 104729) % 999983, repeat(['x', 'y', 'z'][number % 3 + 1], 200) FROM numbers(15000);
INSERT INTO t_dp_glm_other SELECT number + 15000, (number * 104729 + 7) % 999983, repeat(['x', 'y', 'z'][number % 3 + 1], 200) FROM numbers(15000);

SELECT countIf(explain LIKE '%JoinLogical (Rows of the global lazy materialization)%')
FROM (EXPLAIN SELECT a.payload, b.k FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
    INNER JOIN t_dp_glm_other AS b ON a.id = b.id SETTINGS make_distributed_plan = 1);
SELECT 'local left', count(), sum(cityHash64(a.id, a.payload, b.k))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a INNER JOIN t_dp_glm_other AS b ON a.id = b.id;
SELECT 'distributed left', count(), sum(cityHash64(a.id, a.payload, b.k))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a INNER JOIN t_dp_glm_other AS b ON a.id = b.id
SETTINGS make_distributed_plan = 1;

SELECT countIf(explain LIKE '%JoinLogical (Rows of the global lazy materialization)%')
FROM (EXPLAIN SELECT b.id, a.payload FROM t_dp_glm_other AS b
    LEFT JOIN (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 7 OFFSET 5) AS a ON a.id = b.id SETTINGS make_distributed_plan = 1);
SELECT 'local right', count(), sum(cityHash64(b.id, a.payload, b.payload))
FROM t_dp_glm_other AS b LEFT JOIN (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 7 OFFSET 5) AS a ON a.id = b.id;
SELECT 'distributed right', count(), sum(cityHash64(b.id, a.payload, b.payload))
FROM t_dp_glm_other AS b LEFT JOIN (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 7 OFFSET 5) AS a ON a.id = b.id
SETTINGS make_distributed_plan = 1;

SELECT countIf(explain LIKE '%JoinLogical (Rows of the global lazy materialization)%')
FROM (EXPLAIN SELECT a.payload, b.payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
    INNER JOIN (SELECT id, k, payload FROM t_dp_glm_other ORDER BY k, id LIMIT 10) AS b ON a.id % 7 = b.id % 7
    SETTINGS make_distributed_plan = 1);
SELECT 'local both', count(), sum(cityHash64(a.id, b.id, a.payload, b.payload))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
INNER JOIN (SELECT id, k, payload FROM t_dp_glm_other ORDER BY k, id LIMIT 10) AS b ON a.id % 7 = b.id % 7;
SELECT 'distributed both', count(), sum(cityHash64(a.id, b.id, a.payload, b.payload))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
INNER JOIN (SELECT id, k, payload FROM t_dp_glm_other ORDER BY k, id LIMIT 10) AS b ON a.id % 7 = b.id % 7
SETTINGS make_distributed_plan = 1;
-- Both sides read the same table.
SELECT 'local both same table', count(), sum(cityHash64(a.id, b.id, a.payload, b.payload))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
INNER JOIN (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 10) AS b ON a.id % 7 = b.id % 7;
SELECT 'distributed both same table', count(), sum(cityHash64(a.id, b.id, a.payload, b.payload))
FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 10) AS a
INNER JOIN (SELECT id, k, payload FROM t_dp_glm ORDER BY k DESC, id LIMIT 10) AS b ON a.id % 7 = b.id % 7
SETTINGS make_distributed_plan = 1;

-- The subquery of `IN` is planned when its set is built, so `EXPLAIN` does not show it: see the reads below.
SELECT 'local IN', count(), sum(cityHash64(id, payload))
FROM t_dp_glm_other WHERE (id, payload) IN (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10);
SELECT 'distributed IN', count(), sum(cityHash64(id, payload))
FROM t_dp_glm_other WHERE (id, payload) IN (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10)
SETTINGS make_distributed_plan = 1, log_comment = '06004_in_lazy';
SELECT 'distributed IN plain', count(), sum(cityHash64(id, payload))
FROM t_dp_glm_other WHERE (id, payload) IN (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 10)
SETTINGS make_distributed_plan = 1, distributed_plan_global_lazy_materialization = 0, log_comment = '06004_in_plain';

SELECT '-- outer shapes';
-- A top-K subquery under `UNION ALL`, a CTE used twice, an aggregate, a window function or another top-K.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') FROM (EXPLAIN
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 5)
    UNION ALL
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm WHERE id % 3 = 2 ORDER BY k DESC, id LIMIT 7)
    SETTINGS make_distributed_plan = 1);
SELECT 'local union', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 5)
    UNION ALL
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm WHERE id % 3 = 2 ORDER BY k DESC, id LIMIT 7));
SELECT 'distributed union', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 5)
    UNION ALL
    SELECT id, payload FROM (SELECT id, payload FROM t_dp_glm WHERE id % 3 = 2 ORDER BY k DESC, id LIMIT 7))
SETTINGS make_distributed_plan = 1;
SELECT 'local CTE twice', count(), sum(cityHash64(id, payload)) FROM (
    WITH top AS (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 6)
    SELECT a.id AS id, b.payload AS payload FROM top AS a INNER JOIN top AS b ON a.id = b.id);
SELECT 'distributed CTE twice', count(), sum(cityHash64(id, payload)) FROM (
    WITH top AS (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 6)
    SELECT a.id AS id, b.payload AS payload FROM top AS a INNER JOIN top AS b ON a.id = b.id)
SETTINGS make_distributed_plan = 1;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') FROM (EXPLAIN
    SELECT sum(cityHash64(payload)), uniqExact(payload), max(id) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 9)
    SETTINGS make_distributed_plan = 1);
SELECT 'local aggregate', sum(cityHash64(payload)), uniqExact(payload), max(id) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 9);
SELECT 'distributed aggregate', sum(cityHash64(payload)), uniqExact(payload), max(id) FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 9)
SETTINGS make_distributed_plan = 1;
SELECT 'local GROUP BY', arraySort(groupArray((first, c))) FROM (
    SELECT substring(payload, 1, 1) AS first, count() AS c FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 20) GROUP BY first);
SELECT 'distributed GROUP BY', arraySort(groupArray((first, c))) FROM (
    SELECT substring(payload, 1, 1) AS first, count() AS c FROM (SELECT id, payload FROM t_dp_glm ORDER BY k, id LIMIT 20) GROUP BY first)
SETTINGS make_distributed_plan = 1;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') FROM (EXPLAIN
    SELECT id, sum(length(payload)) OVER (ORDER BY k, id ROWS UNBOUNDED PRECEDING) FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 8)
    SETTINGS make_distributed_plan = 1);
SELECT 'local window', count(), sum(cityHash64(id, s, r)) FROM (
    SELECT id, sum(length(payload)) OVER (ORDER BY k, id ROWS UNBOUNDED PRECEDING) AS s, row_number() OVER (ORDER BY k, id) AS r
    FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 8));
SELECT 'distributed window', count(), sum(cityHash64(id, s, r)) FROM (
    SELECT id, sum(length(payload)) OVER (ORDER BY k, id ROWS UNBOUNDED PRECEDING) AS s, row_number() OVER (ORDER BY k, id) AS r
    FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 8))
SETTINGS make_distributed_plan = 1;
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%') FROM (EXPLAIN
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) ORDER BY k, id LIMIT 10
    SETTINGS make_distributed_plan = 1);
SELECT 'local nested', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) ORDER BY k, id LIMIT 10);
SELECT 'distributed nested', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) ORDER BY k, id LIMIT 10)
SETTINGS make_distributed_plan = 1;
SELECT 'local nested other order', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) ORDER BY id DESC LIMIT 10 OFFSET 3);
SELECT 'distributed nested other order', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) ORDER BY id DESC LIMIT 10 OFFSET 3)
SETTINGS make_distributed_plan = 1;
SELECT 'local nested filter', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) WHERE id % 2 = 0 ORDER BY k DESC, id LIMIT 10);
SELECT 'distributed nested filter', count(), sum(cityHash64(id, payload)) FROM (
    SELECT id, payload FROM (SELECT id, k, payload FROM t_dp_glm ORDER BY k, id LIMIT 100) WHERE id % 2 = 0 ORDER BY k DESC, id LIMIT 10)
SETTINGS make_distributed_plan = 1;

SELECT '-- projections and forced indexes';
-- A task does not serve a read that numbers its rows like the initiator from a projection, whose `_part_offset` is the
-- offset in the projection part.
CREATE TABLE t_dp_glm_projection (id UInt64, k UInt64, p String, PROJECTION by_k (SELECT id, k ORDER BY k))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 256;
INSERT INTO t_dp_glm_projection SELECT number, 20000 - number, toString(number) FROM numbers(20000);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, k, p FROM t_dp_glm_projection WHERE k <= 100 ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT 'local', groupArray(id), groupArray(k), groupArray(p)
FROM (SELECT id, k, p FROM t_dp_glm_projection WHERE k <= 100 ORDER BY k LIMIT 5);
SELECT 'distributed', groupArray(id), groupArray(k), groupArray(p)
FROM (SELECT id, k, p FROM t_dp_glm_projection WHERE k <= 100 ORDER BY k LIMIT 5) SETTINGS make_distributed_plan = 1;
SELECT 'distributed not bucketed', groupArray(id), groupArray(k), groupArray(p)
FROM (SELECT id, k, p FROM t_dp_glm_projection WHERE k <= 100 ORDER BY k LIMIT 5)
SETTINGS make_distributed_plan = 1, distributed_plan_max_rows_to_broadcast = 1000000;
-- The read of the second pass has no condition on the indexes these settings require.
CREATE TABLE t_dp_glm_forced (d Date, id UInt64, k UInt64, p String) ENGINE = MergeTree PARTITION BY d ORDER BY id
SETTINGS index_granularity = 256;
INSERT INTO t_dp_glm_forced SELECT toDate('2026-01-01') + number % 3, number, cityHash64(number), toString(number) FROM numbers(20000);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, p FROM t_dp_glm_forced WHERE id >= 19000 ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, p FROM t_dp_glm_forced WHERE id >= 19000 ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1, force_primary_key = 1);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, p FROM t_dp_glm_forced WHERE d = '2026-01-02' ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1, force_index_by_date = 1);
SELECT 'local', count(), sum(cityHash64(id, p)) FROM (SELECT id, p FROM t_dp_glm_forced WHERE id >= 19000 ORDER BY k LIMIT 5);
SELECT 'distributed force_primary_key', count(), sum(cityHash64(id, p))
FROM (SELECT id, p FROM t_dp_glm_forced WHERE id >= 19000 ORDER BY k LIMIT 5) SETTINGS make_distributed_plan = 1, force_primary_key = 1;
SELECT 'local', count(), sum(cityHash64(id, p)) FROM (SELECT id, p FROM t_dp_glm_forced WHERE d = '2026-01-02' ORDER BY k LIMIT 5);
SELECT 'distributed force_index_by_date', count(), sum(cityHash64(id, p))
FROM (SELECT id, p FROM t_dp_glm_forced WHERE d = '2026-01-02' ORDER BY k LIMIT 5) SETTINGS make_distributed_plan = 1, force_index_by_date = 1;
-- A non-deterministic virtual column can have another value for the same row on the node of the second read, as the disk
-- of a part does with tiered storage.
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, p FROM t_dp_glm_forced WHERE _disk_name != '' ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Rows of the global lazy materialization%')
FROM (EXPLAIN SELECT id, p, _disk_name FROM t_dp_glm_forced ORDER BY k LIMIT 5 SETTINGS make_distributed_plan = 1);
SELECT 'local', count(), sum(cityHash64(id, p)) FROM (SELECT id, p FROM t_dp_glm_forced WHERE _disk_name != '' ORDER BY k LIMIT 5);
SELECT 'distributed _disk_name', count(), sum(cityHash64(id, p))
FROM (SELECT id, p FROM t_dp_glm_forced WHERE _disk_name != '' ORDER BY k LIMIT 5) SETTINGS make_distributed_plan = 1;

SELECT '-- part starting offsets';
-- Every task numbers the rows like the initiator, in a bucketed read and in a read that is not split into buckets: the
-- global row indexes of the table are 0 to 59999, whatever its parts are.
SELECT 'local', count(), uniqExact(g), min(g), max(g), sum(g) FROM (SELECT _part_starting_offset + _part_offset AS g FROM t_dp_glm);
SELECT 'distributed', count(), uniqExact(g), min(g), max(g), sum(g) FROM (SELECT _part_starting_offset + _part_offset AS g FROM t_dp_glm)
SETTINGS make_distributed_plan = 1;
SELECT 'distributed not bucketed', count(), uniqExact(g), min(g), max(g), sum(g) FROM (SELECT _part_starting_offset + _part_offset AS g FROM t_dp_glm)
SETTINGS make_distributed_plan = 1, distributed_plan_max_rows_to_broadcast = 1000000;
-- With a condition on the global row index, which the initiator analyzes with its numbering, and the tasks do not.
SELECT 'local', count(), sum(g) FROM (SELECT _part_starting_offset + _part_offset AS g FROM t_dp_glm WHERE g BETWEEN 19000 AND 41000);
SELECT 'distributed', count(), sum(g) FROM (SELECT _part_starting_offset + _part_offset AS g FROM t_dp_glm WHERE g BETWEEN 19000 AND 41000)
SETTINGS make_distributed_plan = 1;

SYSTEM FLUSH LOGS query_log;

SELECT '-- reads';
-- The second pass prunes granules with the runtime filter and reads the wide column of a few granules only.
WITH
    (
        SELECT sum(task.read_bytes)
        FROM system.query_log AS task
        WHERE task.type = 'QueryFinish' AND NOT task.is_initial_query AND task.event_date >= yesterday()
            AND task.initial_query_id IN (
                SELECT query_id FROM system.query_log
                WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06004_lazy' AND event_date >= yesterday())
    ) AS lazy_bytes,
    (
        SELECT sum(task.read_bytes)
        FROM system.query_log AS task
        WHERE task.type = 'QueryFinish' AND NOT task.is_initial_query AND task.event_date >= yesterday()
            AND task.initial_query_id IN (
                SELECT query_id FROM system.query_log
                WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06004_plain' AND event_date >= yesterday())
    ) AS plain_bytes
SELECT lazy_bytes > 0, lazy_bytes * 2 < plain_bytes;
SELECT sum(task.ProfileEvents['RuntimeFilterGranulesDropped']) > 0
FROM system.query_log AS task
WHERE task.type = 'QueryFinish' AND NOT task.is_initial_query AND task.event_date >= yesterday()
    AND task.initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06004_lazy' AND event_date >= yesterday());
-- The same for the subquery of `IN`.
WITH
    (
        SELECT sum(task.read_bytes)
        FROM system.query_log AS task
        WHERE task.type = 'QueryFinish' AND NOT task.is_initial_query AND task.event_date >= yesterday()
            AND task.initial_query_id IN (
                SELECT query_id FROM system.query_log
                WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06004_in_lazy' AND event_date >= yesterday())
    ) AS lazy_bytes,
    (
        SELECT sum(task.read_bytes)
        FROM system.query_log AS task
        WHERE task.type = 'QueryFinish' AND NOT task.is_initial_query AND task.event_date >= yesterday()
            AND task.initial_query_id IN (
                SELECT query_id FROM system.query_log
                WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06004_in_plain' AND event_date >= yesterday())
    ) AS plain_bytes
SELECT lazy_bytes > 0, lazy_bytes * 2 < plain_bytes;

DROP TABLE t_dp_glm;
DROP TABLE t_dp_glm_final;
DROP TABLE t_dp_glm_key_name;
DROP TABLE t_dp_glm_default;
DROP TABLE t_dp_glm_default_dep;
DROP TABLE t_dp_glm_mutation;
DROP TABLE t_dp_glm_conversion;
DROP TABLE t_dp_glm_clear;
DROP TABLE t_dp_glm_other;
DROP TABLE t_dp_glm_projection;
DROP TABLE t_dp_glm_forced;
