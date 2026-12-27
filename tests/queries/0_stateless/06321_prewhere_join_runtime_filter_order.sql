-- Random settings limits: optimize_move_to_prewhere=(1, 1); query_plan_optimize_prewhere=(1, 1); enable_multiple_prewhere_read_steps=(1, 1); allow_reorder_prewhere_conditions=(1, 1); move_all_conditions_to_prewhere=(1, 1); use_statistics=(0, 0); query_plan_optimize_join_order_randomize=(0, 0); join_runtime_filter_min_probe_rows=(0, 0)

-- A join runtime filter runs after the other PREWHERE conditions, the primary key ones included (#131237),
-- but before a lazily evaluated condition (e.g. a regular expression) that reads no less data than it (#135667).
-- Each case checks the relative order of the conditions in the PREWHERE filter of the probe table, then the result.

SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET move_primary_key_columns_to_end_of_prewhere = 1, use_query_condition_cache = 0, short_circuit_function_evaluation = 'enable';
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 0, query_plan_join_swap_table = 'false';
SET use_join_disjunctions_push_down = 1;
SET join_algorithm = 'hash', max_rows_in_join = 0;

DROP TABLE IF EXISTS t_rf_pk;
DROP TABLE IF EXISTS t_rf_pk_stats;
DROP TABLE IF EXISTS t_rf_pk_compact;
DROP TABLE IF EXISTS t_rf_pk_mixed;
DROP TABLE IF EXISTS t_rf_pk_build;
DROP TABLE IF EXISTS t_rf_regex;
DROP TABLE IF EXISTS t_rf_regex_compact;
DROP TABLE IF EXISTS t_rf_regex_build;
DROP TABLE IF EXISTS t_rf_small;
DROP TABLE IF EXISTS t_rf_small_build;
DROP TABLE IF EXISTS t_rf_group;
DROP TABLE IF EXISTS t_rf_group_build;
DROP TABLE IF EXISTS t_rf_default;
DROP TABLE IF EXISTS t_rf_default_build;
DROP TABLE IF EXISTS t_rf_convert;
DROP TABLE IF EXISTS t_rf_convert_build;
DROP TABLE IF EXISTS t_rf_key;
DROP TABLE IF EXISTS t_rf_key_build;
DROP TABLE IF EXISTS t_rf_wide_key;
DROP TABLE IF EXISTS t_rf_wide_key_build;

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
SELECT position(e, 'like(c2') > 0 AND position(e, 'greaterOrEquals(c1') > 0 AND position(e, '__applyFilter(') > position(e, 'like(c2')
    AND position(e, '__applyFilter(') > position(e, 'greaterOrEquals(c1')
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

-- #135667: the runtime filter on `c2` keeps 2% of the rows, the regular expressions read the long `s1`.
CREATE TABLE t_rf_regex (c1 UInt32, c2 UInt32, d Date, ds UInt16, s1 String, f UInt8, ty LowCardinality(String), ca LowCardinality(String), co DateTime('UTC'))
ENGINE = ReplacingMergeTree(co) PARTITION BY toYYYYMM(d) ORDER BY (c1, c2, d, ds)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_regex SELECT number % 1000, number % 5000, toDate('2026-09-01') + (number % 80), intDiv(number, 5000),
    if(number % 7 = 0,
        concat('charlie  ', toString(number % 977), '  pay   ', toString(number % 331), ' ', repeat('word  ', 20)),
        concat('item  ', toString(number % 977), '   note ', toString(number % 13), '  pay   ', toString(number % 331), ' ', repeat('word  ', 20))),
    number % 2, concat('T', toString(number % 3)), if(number % 4 = 0, 'K1', 'K2'), toDateTime('2026-11-01 00:00:00', 'UTC')
FROM numbers(100000);

CREATE TABLE t_rf_regex_compact AS t_rf_regex
ENGINE = ReplacingMergeTree(co) PARTITION BY toYYYYMM(d) ORDER BY (c1, c2, d, ds)
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_regex_compact SELECT * FROM t_rf_regex;

CREATE TABLE t_rf_regex_build (c1 UInt32, c2 UInt32, b LowCardinality(String), co DateTime64(3)) ENGINE = ReplacingMergeTree(co) ORDER BY (c1, c2);
INSERT INTO t_rf_regex_build SELECT number % 1000, number, if(number % 50 = 0, 'b1', 'b0'), toDateTime64('2026-01-01 00:00:00', 3) FROM numbers(5000);

SELECT '-- The runtime filter runs before the regular expressions pushed down from the OR';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(') > 0 AND position(e, '__applyFilter(') < position(e, 'match(')
FROM (
    EXPLAIN actions = 1
    WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
    SELECT a.b, t.ty, count() AS n1, countIf(t.ca = 'K1') AS n2, countIf(t.ca != 'K1') AS n3
    FROM t_rf_regex AS t INNER JOIN q AS a ON a.c2 = t.c2
    WHERE (t.d >= (toDate('2026-11-11') - 90)) AND (t.f = 0)
        AND (((a.b = 'b1') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}'))
            OR ((a.b = 'b2') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^DELTA(?: -)? DELTA ECHO - FOXTROT [0-9]+ ?.{1,16}'))
            OR ((a.b = 'b3') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^ECHO-DELTA .{1,16}'))
            OR ((a.b IN ('b4', 'b5')) AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^GOLF/DELTA FROM .{1,16}'))
            OR ((a.b IN ('b6', 'b7')) AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^HOTEL ALPHA .{1,16}'))
            OR ((a.b = 'b8') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:HOTEL[-0-9]*|[0-9]{4,8}) .{1,16}'))
            OR ((a.b = 'b9') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^INDIA JULIET .{1,16}'))
            OR ((a.b = 'b10') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^[0-9]{7} .{1,16}')))
    GROUP BY a.b, t.ty)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
SELECT a.b, t.ty, count() AS n1, countIf(t.ca = 'K1') AS n2, countIf(t.ca != 'K1') AS n3
FROM t_rf_regex AS t INNER JOIN q AS a ON a.c2 = t.c2
WHERE (t.d >= (toDate('2026-11-11') - 90)) AND (t.f = 0)
    AND (((a.b = 'b1') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}'))
        OR ((a.b = 'b2') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^DELTA(?: -)? DELTA ECHO - FOXTROT [0-9]+ ?.{1,16}'))
        OR ((a.b = 'b3') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^ECHO-DELTA .{1,16}'))
        OR ((a.b IN ('b4', 'b5')) AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^GOLF/DELTA FROM .{1,16}'))
        OR ((a.b IN ('b6', 'b7')) AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^HOTEL ALPHA .{1,16}'))
        OR ((a.b = 'b8') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:HOTEL[-0-9]*|[0-9]{4,8}) .{1,16}'))
        OR ((a.b = 'b9') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^INDIA JULIET .{1,16}'))
        OR ((a.b = 'b10') AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^[0-9]{7} .{1,16}')))
GROUP BY a.b, t.ty ORDER BY a.b, t.ty;

SELECT '-- The same with one branch';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(') > 0 AND position(e, '__applyFilter(') < position(e, 'match(')
FROM (
    EXPLAIN actions = 1
    WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
    SELECT a.b, t.ty, count() FROM t_rf_regex AS t INNER JOIN q AS a ON a.c2 = t.c2
    WHERE t.d >= (toDate('2026-11-11') - 90) AND t.f = 0
        AND a.b = 'b1' AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}')
    GROUP BY a.b, t.ty)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
SELECT a.b, t.ty, count() FROM t_rf_regex AS t INNER JOIN q AS a ON a.c2 = t.c2
WHERE t.d >= (toDate('2026-11-11') - 90) AND t.f = 0
    AND a.b = 'b1' AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}')
GROUP BY a.b, t.ty ORDER BY a.b, t.ty;

SELECT '-- With compact parts the size of the runtime filter is not known, so it stays after the regular expression';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(') > 0 AND position(e, '__applyFilter(') > position(e, 'match(')
FROM (
    EXPLAIN actions = 1
    WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
    SELECT a.b, t.ty, count() FROM t_rf_regex_compact AS t INNER JOIN q AS a ON a.c2 = t.c2
    WHERE t.d >= (toDate('2026-11-11') - 90) AND t.f = 0
        AND a.b = 'b1' AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}')
    GROUP BY a.b, t.ty)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
WITH q AS (SELECT c2, any(b) AS b FROM t_rf_regex_build GROUP BY c2)
SELECT a.b, t.ty, count() FROM t_rf_regex_compact AS t INNER JOIN q AS a ON a.c2 = t.c2
WHERE t.d >= (toDate('2026-11-11') - 90) AND t.f = 0
    AND a.b = 'b1' AND match(replaceRegexpAll(upper(t.s1), '\\s+', ' '), '^(?:ALPHA BRAVO [0-9]{6}|CHARLIE) .{1,16}')
GROUP BY a.b, t.ty ORDER BY a.b, t.ty;

-- `v` is small, `w` is long; neither is in the key.
CREATE TABLE t_rf_small (n UInt32, v String, w String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_small SELECT number, concat('V', toString(number % 100), if(number % 10 = 0, 'X', '')), concat(hex(sipHash128(number)), hex(sipHash128(number + 1)))
FROM numbers(100000);
CREATE TABLE t_rf_small_build (w String) ENGINE = MergeTree ORDER BY w;
INSERT INTO t_rf_small_build SELECT concat(hex(sipHash128(number)), hex(sipHash128(number + 1))) FROM numbers(20000) WHERE number % 100 = 0;

SELECT '-- The runtime filter on the long column stays after the LIKE on the small column';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(v') > 0 AND position(e, '__applyFilter(') > position(e, 'like(v')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_small AS t INNER JOIN t_rf_small_build AS b ON t.w = b.w WHERE t.v LIKE '%X%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_small AS t INNER JOIN t_rf_small_build AS b ON t.w = b.w WHERE t.v LIKE '%X%';

SELECT '-- The runtime filter stays after a condition that is not computed lazily';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'greater(n') > 0 AND position(e, '__applyFilter(') > position(e, 'greater(n')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_small AS t INNER JOIN t_rf_small_build AS b ON t.w = b.w WHERE t.n > 5)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_small AS t INNER JOIN t_rf_small_build AS b ON t.w = b.w WHERE t.n > 5;

-- `v` is longer than `id`; `match` is computed only for the rows `v = 'keep'` passes.
CREATE TABLE t_rf_group (id UInt64, v String, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_group SELECT number, if(number % 100 = 0, 'keep', concat(lower(hex(sipHash128(number))), lower(hex(sipHash128(number + 1))))), 'x'
FROM numbers(100000);
CREATE TABLE t_rf_group_build (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rf_group_build SELECT number FROM numbers(100000);

SELECT '-- The runtime filter stays after a condition that is computed lazily only after a condition on the same column';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(v') > 0 AND position(e, 'equals(v') > 0 AND position(e, '__applyFilter(') > position(e, 'match(v')
    AND position(e, '__applyFilter(') > position(e, 'equals(v')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_group AS t INNER JOIN t_rf_group_build AS b ON t.id = b.id
    WHERE t.v = 'keep' AND match(t.v, '^keep$'))
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_group AS t INNER JOIN t_rf_group_build AS b ON t.id = b.id WHERE t.v = 'keep' AND match(t.v, '^keep$');

-- `id` is added after the first part was written, so that part computes it from `s`, which fails for 'bad'.
CREATE TABLE t_rf_default (s String, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
SYSTEM STOP MERGES t_rf_default;
INSERT INTO t_rf_default SELECT if(number % 100 = 0, '0', 'bad'), 'x' FROM numbers(100000);
ALTER TABLE t_rf_default ADD COLUMN id UInt64 DEFAULT toUInt64(s);
INSERT INTO t_rf_default (s, pad, id) SELECT concat(lower(hex(sipHash128(number))), lower(hex(sipHash128(number + 1)))), 'x', number
FROM numbers(100000);
CREATE TABLE t_rf_default_build (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rf_default_build VALUES (0);

SELECT '-- The runtime filter stays after a condition when its column is computed from a default expression in an older part';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(s') > 0 AND position(e, '__applyFilter(') > position(e, 'match(s')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_default AS t INNER JOIN t_rf_default_build AS b ON t.id = b.id
    WHERE match(t.s, '^[0-9]+$') SETTINGS join_runtime_filter_min_probe_rows = 0)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_default AS t INNER JOIN t_rf_default_build AS b ON t.id = b.id WHERE match(t.s, '^[0-9]+$')
SETTINGS join_runtime_filter_min_probe_rows = 0;

-- `id` is changed to UInt64 with the mutation killed, so the part still stores it as a String and converts it on read, which fails for 'bad'.
CREATE TABLE t_rf_convert (s String, id String, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
SYSTEM STOP MERGES t_rf_convert;
INSERT INTO t_rf_convert SELECT concat(if(number % 100 = 0, 'keep', 'bad'), lower(hex(sipHash128(number))), repeat('x', 100)),
    if(number % 100 = 0, '0', 'bad'), 'x'
FROM numbers(100000);
ALTER TABLE t_rf_convert MODIFY COLUMN id UInt64 SETTINGS mutations_sync = 0, alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_rf_convert' FORMAT Null;
CREATE TABLE t_rf_convert_build (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rf_convert_build VALUES (0);

SELECT '-- The runtime filter stays after a condition when a part converts its column on read';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'match(s') > 0 AND position(e, '__applyFilter(') > position(e, 'match(s')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_convert AS t INNER JOIN t_rf_convert_build AS b ON t.id = b.id
    WHERE match(t.s, '^keep') SETTINGS join_runtime_filter_min_probe_rows = 0)
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_convert AS t INNER JOIN t_rf_convert_build AS b ON t.id = b.id WHERE match(t.s, '^keep')
SETTINGS join_runtime_filter_min_probe_rows = 0;

-- The key column `k` is long, the runtime filter is on the small `id`.
CREATE TABLE t_rf_key (k String, id UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_key SELECT concat('K', toString(number % 50), hex(sipHash128(number))), number FROM numbers(100000);
CREATE TABLE t_rf_key_build (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_rf_key_build SELECT number FROM numbers(10000) WHERE number % 100 = 1;

SELECT '-- The runtime filter on the small column runs before the LIKE on the long key column';
-- `LIKE 'K1%'` may be rewritten to `startsWith`.
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e, greatest(position(e, 'like(k'), position(e, 'startsWith(k')) AS key_condition
SELECT key_condition > 0 AND position(e, '__applyFilter(') < key_condition
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_key AS t INNER JOIN t_rf_key_build AS b ON t.id = b.id WHERE t.k LIKE 'K1%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_key AS t INNER JOIN t_rf_key_build AS b ON t.id = b.id WHERE t.k LIKE 'K1%';

-- The key column `url` is long but compresses better than the short `tag`.
CREATE TABLE t_rf_wide_key (d UInt32, url String, k UInt32, tag String) ENGINE = MergeTree ORDER BY (d, url, k)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', default_compression_codec = 'LZ4';
INSERT INTO t_rf_wide_key SELECT intDiv(number, 50000), concat('https://example.com/', repeat('segment/', 20), toString(intDiv(number % 50000, 500))),
    number % 1000, substring(hex(sipHash128(number)), 1, 8)
FROM numbers(100000);
CREATE TABLE t_rf_wide_key_build (url String) ENGINE = MergeTree ORDER BY url;
INSERT INTO t_rf_wide_key_build SELECT concat('https://example.com/', repeat('segment/', 20), toString(number)) FROM numbers(10);

SELECT '-- The runtime filter on the long key column stays after the LIKE on the short column, although the key column compresses better';
SELECT sumIf(column_data_compressed_bytes, column = 'url') < sumIf(column_data_compressed_bytes, column = 'tag'),
    sumIf(column_data_uncompressed_bytes, column = 'url') > sumIf(column_data_uncompressed_bytes, column = 'tag')
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_rf_wide_key' AND active;
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(tag') > 0 AND position(e, '__applyFilter(') > position(e, 'like(tag')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_wide_key AS t INNER JOIN t_rf_wide_key_build AS b ON t.url = b.url
    WHERE t.d >= 1 AND t.tag LIKE '%AB%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_wide_key AS t INNER JOIN t_rf_wide_key_build AS b ON t.url = b.url WHERE t.d >= 1 AND t.tag LIKE '%AB%';

SELECT '-- The same with a condition on a key column behind the range';
WITH replaceRegexpAll(explain, '__table[0-9]+\\.', '') AS e
SELECT position(e, 'like(tag') > 0 AND position(e, '__applyFilter(') > position(e, 'like(tag')
FROM (
    EXPLAIN actions = 1 SELECT count() FROM t_rf_wide_key AS t INNER JOIN t_rf_wide_key_build AS b ON t.url = b.url
    WHERE t.d >= 1 AND t.k < 500 AND t.tag LIKE '%AB%')
WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%\\_\\_applyFilter%';
SELECT count() FROM t_rf_wide_key AS t INNER JOIN t_rf_wide_key_build AS b ON t.url = b.url WHERE t.d >= 1 AND t.k < 500 AND t.tag LIKE '%AB%';

DROP TABLE t_rf_pk;
DROP TABLE t_rf_pk_stats;
DROP TABLE t_rf_pk_compact;
DROP TABLE t_rf_pk_mixed;
DROP TABLE t_rf_pk_build;
DROP TABLE t_rf_regex;
DROP TABLE t_rf_regex_compact;
DROP TABLE t_rf_regex_build;
DROP TABLE t_rf_small;
DROP TABLE t_rf_small_build;
DROP TABLE t_rf_group;
DROP TABLE t_rf_group_build;
DROP TABLE t_rf_default;
DROP TABLE t_rf_default_build;
DROP TABLE t_rf_convert;
DROP TABLE t_rf_convert_build;
DROP TABLE t_rf_key;
DROP TABLE t_rf_key_build;
DROP TABLE t_rf_wide_key;
DROP TABLE t_rf_wide_key_build;
