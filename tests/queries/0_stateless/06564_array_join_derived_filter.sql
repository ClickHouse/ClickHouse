-- An ordinary ARRAY JOIN of one stored array above a join adds the filter `arr.size0 != 0`.
-- It must not change the result, so the queries run with the setting 0 and 1.

SET query_plan_enable_optimizations = 1, query_plan_filter_push_down = 1, query_plan_merge_filters = 1, optimize_functions_to_subcolumns = 1, query_plan_convert_outer_join_to_inner_join = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_statistics = 1;
SET query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1;
SET query_plan_join_swap_table = 'auto', query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0;
SET enable_parallel_replicas = 0, join_use_nulls = 0;

CREATE TABLE t (id UInt64, arr Array(String), arr2 Array(UInt64), m Map(String, UInt64), payload String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE p (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t SELECT number, if(number % 10 = 0, ['a', 'b'], []), range(number % 3), if(number % 4 = 0, map('k', number), map()), toString(number) FROM numbers(1000);
INSERT INTO p SELECT number FROM numbers(1000);

SELECT '-- inner join';
SELECT x, count(), sum(length(payload)) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x GROUP BY x ORDER BY x SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT x, count(), sum(length(payload)) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x GROUP BY x ORDER BY x SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr SETTINGS query_plan_derive_filter_from_array_join = 1;
SET query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SET query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%';

SELECT '-- map';
SELECT sum(kv.2) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.m AS kv SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT sum(kv.2) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.m AS kv SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT sum(kv.2) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.m AS kv) WHERE explain ILIKE '%Prewhere filter column: %m.size0 != 0%';

SELECT '-- left array join';
SELECT count(), countIf(x = '') FROM t INNER JOIN p ON t.id = p.id LEFT ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count(), countIf(x = '') FROM t INNER JOIN p ON t.id = p.id LEFT ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t INNER JOIN p ON t.id = p.id LEFT ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';

SELECT '-- two arrays';
SELECT x, y FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x, t.arr2 AS y SETTINGS enable_unaligned_array_join = 0, query_plan_derive_filter_from_array_join = 0; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT x, y FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x, t.arr2 AS y SETTINGS enable_unaligned_array_join = 0, query_plan_derive_filter_from_array_join = 1; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

SELECT '-- outer joins';
SELECT count(), sum(p.id) FROM p LEFT JOIN t ON t.id = p.id + 500 ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count(), sum(p.id) FROM p LEFT JOIN t ON t.id = p.id + 500 ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count(), sum(p.id) FROM p LEFT JOIN t ON t.id = p.id + 500 ARRAY JOIN t.arr AS x SETTINGS join_use_nulls = 1, query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM p LEFT JOIN t ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM p LEFT JOIN t ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS query_plan_convert_outer_join_to_inner_join = 0) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t RIGHT JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t FULL JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';

SELECT '-- direct join, natural join without common columns';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM p INNER JOIN t ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS join_algorithm = 'direct') WHERE explain ILIKE '%size0% != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS join_algorithm = 'direct') WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM t NATURAL JOIN numbers(3) ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%';

SELECT '-- any joins';
CREATE TABLE dup (id UInt64, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO dup VALUES (1, []), (1, ['a']);
CREATE TABLE one (id UInt64) ENGINE = Memory;
INSERT INTO one VALUES (1);
SELECT count() FROM p ANY INNER JOIN dup ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM p ANY INNER JOIN dup ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM dup ANY INNER JOIN p ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM dup ANY INNER JOIN p ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM one ANY LEFT JOIN dup ON one.id = dup.id ARRAY JOIN dup.arr SETTINGS join_any_take_last_row = 1, join_algorithm = 'hash', max_threads = 1, query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM one ANY LEFT JOIN dup ON one.id = dup.id ARRAY JOIN dup.arr SETTINGS join_any_take_last_row = 1, join_algorithm = 'hash', max_threads = 1, query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM p ANY RIGHT JOIN dup ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS any_join_distinct_right_table_keys = 1, query_plan_derive_filter_from_array_join = 0;
SELECT count() FROM p ANY RIGHT JOIN dup ON p.id = dup.id ARRAY JOIN dup.arr SETTINGS any_join_distinct_right_table_keys = 1, query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t ANY LEFT JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t PASTE JOIN p ARRAY JOIN t.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t, p ARRAY JOIN t.arr AS x WHERE t.id = p.id) WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%';

SELECT '-- chain';
SELECT count(), sum(y) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x ARRAY JOIN t.arr2 AS y SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count(), sum(y) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x ARRAY JOIN t.arr2 AS y SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, y FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x ARRAY JOIN t.arr2 AS y)
WHERE explain ILIKE '%Prewhere filter column: %arr.size0 != 0%' AND explain ILIKE '%Prewhere filter column: %arr2.size0 != 0%';

SELECT '-- not derived';
CREATE TABLE replacing (id UInt64, version UInt64, arr Array(String)) ENGINE = ReplacingMergeTree(version) ORDER BY id;
SYSTEM STOP MERGES replacing;
INSERT INTO replacing VALUES (1, 1, ['old']), (2, 1, ['a']);
INSERT INTO replacing VALUES (1, 2, []);
CREATE TABLE named (id UInt64, arr Array(String), `arr.size0` UInt64) ENGINE = Memory;
INSERT INTO named VALUES (1, ['a'], 0), (2, [], 5);
SELECT x, r.id FROM replacing AS r FINAL INNER JOIN p ON r.id = p.id ARRAY JOIN r.arr AS x SETTINGS optimize_move_to_prewhere_if_final = 1, query_plan_derive_filter_from_array_join = 1;
SELECT x, r.id FROM replacing AS r INNER JOIN p ON r.id = p.id ARRAY JOIN r.arr AS x SETTINGS final = 1, optimize_move_to_prewhere_if_final = 1, query_plan_derive_filter_from_array_join = 1;
SELECT x, n.id FROM named AS n INNER JOIN p ON n.id = p.id ARRAY JOIN n.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, r.id FROM replacing AS r FINAL INNER JOIN p ON r.id = p.id ARRAY JOIN r.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, n.id FROM named AS n INNER JOIN p ON n.id = p.id ARRAY JOIN n.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, t.id FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN range(t.id % 3) AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, s.id FROM (SELECT id, arr FROM t LIMIT 100) AS s INNER JOIN p ON s.id = p.id ARRAY JOIN s.arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, id FROM t ARRAY JOIN arr AS x) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t ARRAY JOIN t.arr AS x INNER JOIN p ON t.id = p.id) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS query_plan_merge_filters = 0) WHERE explain ILIKE '%size0 != 0%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS join_use_nulls = 1) WHERE explain ILIKE '%size0 != 0%';

SELECT '-- explicit prewhere, column limit';
SELECT count(), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x PREWHERE length(t.arr) < 3 SETTINGS max_columns_to_read = 0;
SELECT sum(length(x)), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS max_columns_to_read = 2;
SELECT sum(length(x)), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x PREWHERE t.payload != '0' SETTINGS max_columns_to_read = 3;

SELECT '-- only the sizes are read';
SELECT count(), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count(), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT countIf(explain ILIKE '%Prewhere filter column: %arr.size0 != 0%'), countIf(explain ILIKE '%(only sizes)%')
FROM (EXPLAIN actions = 1 SELECT count(), sum(t.id) FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr);

SELECT '-- the join sides stay';
SELECT (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 0) WHERE explain ILIKE '%ReadFromMergeTree%')
     = (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x SETTINGS query_plan_derive_filter_from_array_join = 1) WHERE explain ILIKE '%ReadFromMergeTree%');
SELECT (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x WHERE t.id < 900 SETTINGS query_plan_derive_filter_from_array_join = 0) WHERE explain ILIKE '%ReadFromMergeTree%')
     = (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN SELECT x, payload FROM t INNER JOIN p ON t.id = p.id ARRAY JOIN t.arr AS x WHERE t.id < 900 SETTINGS query_plan_derive_filter_from_array_join = 1) WHERE explain ILIKE '%ReadFromMergeTree%');

SELECT '-- memory, materialized view';
CREATE TABLE mem (id UInt64, arr Array(String)) ENGINE = Memory;
CREATE TABLE dst (id UInt64, x String) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT mem.id AS id, x FROM mem INNER JOIN p ON mem.id = p.id ARRAY JOIN mem.arr AS x;
INSERT INTO mem VALUES (1, []), (2, ['a', 'b']), (3, []);
SELECT * FROM dst ORDER BY id, x;
SELECT mem.id, x FROM mem INNER JOIN p ON mem.id = p.id ARRAY JOIN mem.arr AS x ORDER BY x SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT mem.id, x FROM mem INNER JOIN p ON mem.id = p.id ARRAY JOIN mem.arr AS x ORDER BY x SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT mem.id, x FROM mem INNER JOIN p ON mem.id = p.id ARRAY JOIN mem.arr AS x) WHERE explain ILIKE '%arr.size0 != 0%';

SELECT '-- indexes on the arrays';
CREATE TABLE indexed (id UInt64, arr Array(String), arr2 Array(String), INDEX idx arr2 TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY (arr, id) SETTINGS index_granularity = 8, allow_nullable_key = 1;
INSERT INTO indexed SELECT number, if(number % 2 = 0, [toString(number % 10)], []), if(number = 6, ['x'], ['y']) FROM numbers(1000);
SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE has(i.arr2, 'x') SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE has(i.arr2, 'x') SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT count(), sum(i.id) FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE i.arr = ['4'] SETTINGS query_plan_derive_filter_from_array_join = 0;
SELECT count(), sum(i.id) FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE i.arr = ['4'] SETTINGS query_plan_derive_filter_from_array_join = 1;
SELECT length(old) > 0, old = new FROM (SELECT
    (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE has(i.arr2, 'x') SETTINGS query_plan_derive_filter_from_array_join = 0) WHERE explain ILIKE '%Granules: %/%') AS old,
    (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE has(i.arr2, 'x') SETTINGS query_plan_derive_filter_from_array_join = 1) WHERE explain ILIKE '%Granules: %/%') AS new);
SELECT length(old) > 0, old = new FROM (SELECT
    (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE i.arr = ['4'] SETTINGS query_plan_derive_filter_from_array_join = 0) WHERE explain ILIKE '%Granules: %/%') AS old,
    (SELECT groupArray(trimLeft(explain)) FROM (EXPLAIN indexes = 1 SELECT x, i.id FROM indexed AS i INNER JOIN p ON i.id = p.id ARRAY JOIN i.arr AS x WHERE i.arr = ['4'] SETTINGS query_plan_derive_filter_from_array_join = 1) WHERE explain ILIKE '%Granules: %/%') AS new);

DROP TABLE mv, dst, mem, indexed, named, replacing, one, dup, p, t;
