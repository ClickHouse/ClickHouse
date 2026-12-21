-- Random settings limits: optimize_move_to_prewhere=(1, 1); query_plan_optimize_prewhere=(1, 1); enable_multiple_prewhere_read_steps=(1, 1); allow_reorder_prewhere_conditions=(1, 1); move_all_conditions_to_prewhere=(1, 1); use_statistics=(0, 0); query_plan_optimize_join_order_randomize=(0, 0); join_runtime_filter_min_probe_rows=(0, 0)

-- A join runtime filter runs after the other PREWHERE conditions, the primary key ones included (#131237).
-- Each case checks the relative order of the conditions in the PREWHERE filter of the probe table, then the result.

SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET move_primary_key_columns_to_end_of_prewhere = 1, use_query_condition_cache = 0, short_circuit_function_evaluation = 'enable';
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 0, query_plan_join_swap_table = 'false';

DROP TABLE IF EXISTS t_rf_pk;
DROP TABLE IF EXISTS t_rf_pk_stats;
DROP TABLE IF EXISTS t_rf_pk_compact;
DROP TABLE IF EXISTS t_rf_pk_mixed;
DROP TABLE IF EXISTS t_rf_pk_build;

-- #131237: `c2` is the first key column and small, the runtime filter is on the long `c3`.
CREATE TABLE t_rf_pk (c1 DateTime64(6, 'UTC'), c2 String, c3 String) ENGINE = MergeTree ORDER BY (c2, c1)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_pk SELECT toDateTime64('2020-01-02 00:00:00', 6, 'UTC') + (number % 3600),
    if(number % 200 = 0, concat('K', toString(number % 7), 'Q[AB]@Z'), concat('K', toString(number % 997), '@Z')),
    concat('0x', lower(hex(sipHash128(number))), lower(hex(sipHash128(number + 1))), ':', toString(number % 400))
FROM numbers(100000);

CREATE TABLE t_rf_pk_stats (c1 DateTime64(6, 'UTC'), c2 String, c3 String) ENGINE = MergeTree ORDER BY (c2, c1)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = 'basic, uniq_v2', default_compression_codec = 'LZ4';
INSERT INTO t_rf_pk_stats SELECT * FROM t_rf_pk SETTINGS materialize_statistics_on_insert = 1;

-- Compact parts have no sizes per column.
CREATE TABLE t_rf_pk_compact (c1 DateTime64(6, 'UTC'), c2 String, c3 String) ENGINE = MergeTree ORDER BY (c2, c1)
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_pk_compact SELECT * FROM t_rf_pk;

-- A wide part without the join key, which is added later and written only to a compact part.
CREATE TABLE t_rf_pk_mixed (p UInt8, c1 DateTime64(6, 'UTC'), c2 String) ENGINE = MergeTree PARTITION BY p ORDER BY (c2, c1)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 50000, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_pk_mixed SELECT 0, c1, c2 FROM t_rf_pk;
ALTER TABLE t_rf_pk_mixed ADD COLUMN c3 String;
INSERT INTO t_rf_pk_mixed SELECT 1, c1, c2, c3 FROM t_rf_pk WHERE c1 < toDateTime64('2020-01-02 00:06:00', 6, 'UTC');

CREATE TABLE t_rf_pk_build (k String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_rf_pk_build SELECT concat('0x', lower(hex(sipHash128(number))), lower(hex(sipHash128(number + 1))), ':', toString(number % 400))
FROM numbers(20000) WHERE number % 200 = 0;

SELECT '-- Part types';
SELECT table, partition, part_type FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_rf_pk', 't_rf_pk_compact', 't_rf_pk_mixed') AND active
GROUP BY table, partition, part_type ORDER BY table, partition;

SELECT '-- The runtime filter on the long column runs after the LIKE on the key column';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'greaterOrEquals(c1') > 0 AND position(e, 'like(c2') > position(e, 'greaterOrEquals(c1')
    AND position(e, '__applyFilter(') > position(e, 'like(c2')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_pk AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
    WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_pk AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%';

SELECT '-- The same with statistics';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(c2') > 0 AND position(e, '__applyFilter(') > position(e, 'like(c2')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_pk_stats AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
    WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%' SETTINGS use_statistics = 1)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_pk_stats AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%' SETTINGS use_statistics = 1;

SELECT '-- The same with compact parts';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(c2') > 0 AND position(e, '__applyFilter(') > position(e, 'like(c2')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_pk_compact AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
    WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_pk_compact AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
WHERE t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%';

SELECT '-- The same when only the compact part with the join key is read';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(c2') > 0 AND position(e, '__applyFilter(') > position(e, 'like(c2')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_pk_mixed AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
    WHERE t.p = 1 AND t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_pk_mixed AS t INNER JOIN t_rf_pk_build AS b ON t.c3 = b.k
WHERE t.p = 1 AND t.c1 >= toDateTime('2020-01-01 00:00:00', 'UTC') AND t.c2 LIKE '%Q[AB]@%';

DROP TABLE t_rf_pk;
DROP TABLE t_rf_pk_stats;
DROP TABLE t_rf_pk_compact;
DROP TABLE t_rf_pk_mixed;
DROP TABLE t_rf_pk_build;
