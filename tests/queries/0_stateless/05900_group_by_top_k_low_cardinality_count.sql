-- GROUP BY a single LowCardinality key with count() alone under the GROUP BY top-K heap keeps the count in the hash
-- table and counts the kept rows of every dictionary position of a block. Every result is compared with the same query
-- over the key cast to its nested type without the heap: a nonzero max_rows_to_group_by turns the heap off in a
-- subquery, where enable_group_by_top_k_optimization = 0 does not. CI's profile sets max_rows_to_group_by and randomizes
-- the top-K limit, and a second run could read hash table statistics that turn the heap off, so all of them are pinned.

SET allow_suspicious_low_cardinality_types = 1;
SET enable_group_by_top_k_optimization = 1;
SET max_rows_to_group_by = 0;
SET query_plan_max_limit_for_top_k_optimization = 0;
SET group_by_top_k_optimization_observation_rows = 0;
SET collect_hash_table_stats_during_aggregation = 0;
SET serialize_query_plan = 0;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_top_k_lc_count;
CREATE TABLE t_top_k_lc_count
(
    s LowCardinality(String),
    sn LowCardinality(Nullable(String)),
    w LowCardinality(String),
    u LowCardinality(UInt32),
    h LowCardinality(UInt16),
    f LowCardinality(FixedString(4)),
    d LowCardinality(Float64),
    n UInt64
)
ENGINE = MergeTree ORDER BY n
-- A compact part is read in whole granules, so only a wide part gets the block sizes the lines below pin.
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_top_k_lc_count
SELECT
    concat(if(cityHash64(number) % 2 = 0, 'Key', 'key'), toString(cityHash64(number) % 100)),
    if(number % 97 = 0, NULL, toString(cityHash64(number, 1) % 150)),
    toString(cityHash64(number, 2) % 3000),
    toUInt32(cityHash64(number, 3) % 500),
    toUInt16(cityHash64(number, 4) % 1000),
    toFixedString(toString(cityHash64(number, 5) % 300), 4),
    if(number % 13 = 0, nan, (cityHash64(number, 6) % 200) / 4),
    number
FROM numbers(200000);

SELECT 's_asc',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_threads = 1))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_desc',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s DESC LIMIT 10))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s DESC LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_offset',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 5 OFFSET 7))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 5 OFFSET 7 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_threads',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_threads = 4))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_threads_no_shared_boundary',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10
        SETTINGS max_threads = 4, group_by_top_k_optimization_shared_boundary = 0))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_small_blocks',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_block_size = 1000, max_threads = 1))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 's_tail_only',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_block_size = 50, max_threads = 1))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

-- The NULL key is dictionary position 0 and is counted like any other position.
SELECT 'sn_nulls_last',
    (SELECT groupArray((sn, c)) FROM (SELECT sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS LAST LIMIT 10))
    = (SELECT groupArray((sn, c)) FROM (SELECT CAST(sn AS Nullable(String)) AS sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS LAST LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'sn_nulls_first',
    (SELECT groupArray((sn, c)) FROM (SELECT sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS FIRST LIMIT 10))
    = (SELECT groupArray((sn, c)) FROM (SELECT CAST(sn AS Nullable(String)) AS sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS FIRST LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'sn_desc_nulls_first',
    (SELECT groupArray((sn, c)) FROM (SELECT sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn DESC NULLS FIRST LIMIT 10))
    = (SELECT groupArray((sn, c)) FROM (SELECT CAST(sn AS Nullable(String)) AS sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn DESC NULLS FIRST LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'sn_null_boundary',
    (SELECT groupArray((sn, c)) FROM (SELECT sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS FIRST LIMIT 1 SETTINGS max_threads = 1))
    = (SELECT groupArray((sn, c)) FROM (SELECT CAST(sn AS Nullable(String)) AS sn, count() AS c FROM t_top_k_lc_count GROUP BY sn ORDER BY sn NULLS FIRST LIMIT 1 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'w',
    (SELECT groupArray((w, c)) FROM (SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 10))
    = (SELECT groupArray((w, c)) FROM (SELECT CAST(w AS String) AS w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

-- Most rows are kept and the heap trims many times inside a block.
SELECT 'w_many_kept',
    (SELECT groupArray((w, c)) FROM (SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 1000 SETTINGS max_threads = 1))
    = (SELECT groupArray((w, c)) FROM (SELECT CAST(w AS String) AS w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 1000 SETTINGS max_rows_to_group_by = 1000000000));

-- About one row per dictionary position of a block.
SELECT 'w_single_row_positions',
    (SELECT groupArray((w, c)) FROM (SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w DESC LIMIT 2000 SETTINGS max_block_size = 777))
    = (SELECT groupArray((w, c)) FROM (SELECT CAST(w AS String) AS w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w DESC LIMIT 2000 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'u_asc',
    (SELECT groupArray((u, c)) FROM (SELECT u, count() AS c FROM t_top_k_lc_count GROUP BY u ORDER BY u LIMIT 10))
    = (SELECT groupArray((u, c)) FROM (SELECT CAST(u AS UInt32) AS u, count() AS c FROM t_top_k_lc_count GROUP BY u ORDER BY u LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'u_desc',
    (SELECT groupArray((u, c)) FROM (SELECT u, count() AS c FROM t_top_k_lc_count GROUP BY u ORDER BY u DESC LIMIT 100))
    = (SELECT groupArray((u, c)) FROM (SELECT CAST(u AS UInt32) AS u, count() AS c FROM t_top_k_lc_count GROUP BY u ORDER BY u DESC LIMIT 100 SETTINGS max_rows_to_group_by = 1000000000));

-- A key of 2 bytes uses a fixed hash map, which keeps the evicted keys.
SELECT 'h',
    (SELECT groupArray((h, c)) FROM (SELECT h, count() AS c FROM t_top_k_lc_count GROUP BY h ORDER BY h LIMIT 10))
    = (SELECT groupArray((h, c)) FROM (SELECT CAST(h AS UInt16) AS h, count() AS c FROM t_top_k_lc_count GROUP BY h ORDER BY h LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'f_desc',
    (SELECT groupArray((f, c)) FROM (SELECT f, count() AS c FROM t_top_k_lc_count GROUP BY f ORDER BY f DESC LIMIT 10))
    = (SELECT groupArray((f, c)) FROM (SELECT CAST(f AS FixedString(4)) AS f, count() AS c FROM t_top_k_lc_count GROUP BY f ORDER BY f DESC LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'd_asc',
    (SELECT groupArray((d, c)) FROM (SELECT d, count() AS c FROM t_top_k_lc_count GROUP BY d ORDER BY d LIMIT 10))
    = (SELECT groupArray((d, c)) FROM (SELECT CAST(d AS Float64) AS d, count() AS c FROM t_top_k_lc_count GROUP BY d ORDER BY d LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'd_desc',
    (SELECT groupArray((d, c)) FROM (SELECT d, count() AS c FROM t_top_k_lc_count GROUP BY d ORDER BY d DESC LIMIT 10))
    = (SELECT groupArray((d, c)) FROM (SELECT CAST(d AS Float64) AS d, count() AS c FROM t_top_k_lc_count GROUP BY d ORDER BY d DESC LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

-- A key made by a function in one block of 100000 rows has 32-bit dictionary positions.
SELECT 'function_key_wide_positions',
    (SELECT groupArray((k, c)) FROM (SELECT toLowCardinality(toString(number % 70000)) AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_block_size = 100000))
    = (SELECT groupArray((k, c)) FROM (SELECT toString(number % 70000) AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

-- A key made by a function has its own dictionary in every block.
SELECT 'function_key_dictionary_per_block',
    (SELECT groupArray((k, c)) FROM (SELECT toLowCardinality(concat('k', toString(number % 50))) AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_block_size = 1000))
    = (SELECT groupArray((k, c)) FROM (SELECT concat('k', toString(number % 50)) AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'two_level',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10
        SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'external',
    (SELECT groupArray((w, c)) FROM (SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 100
        SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 1, max_threads = 1))
    = (SELECT groupArray((w, c)) FROM (SELECT CAST(w AS String) AS w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 100 SETTINGS max_rows_to_group_by = 1000000000));

-- The partial results of the shards are merged by key.
SELECT 'remote',
    (SELECT groupArray((s, c)) FROM (SELECT s, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_top_k_lc_count) GROUP BY s ORDER BY s LIMIT 10))
    = (SELECT groupArray((s, c)) FROM (SELECT CAST(s AS String) AS s, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_top_k_lc_count) GROUP BY s ORDER BY s LIMIT 10
        SETTINGS max_rows_to_group_by = 1000000000));

-- LIMIT 2900 of 3000 keys: the heap skips almost no rows within its observation window, so it freezes and the rest of
-- the rows are counted by dictionary position without it.
SELECT 'frozen',
    (SELECT groupArray((w, c)) FROM (SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 2900
        SETTINGS max_threads = 1, max_block_size = 1000, group_by_top_k_optimization_observation_rows = 20000))
    = (SELECT groupArray((w, c)) FROM (SELECT CAST(w AS String) AS w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 2900 SETTINGS max_rows_to_group_by = 1000000000));

-- A spill to disk starts a new heap, and with a small spill limit, which CI randomizes, no heap sees the 20000 rows.
SELECT w, count() AS c FROM t_top_k_lc_count GROUP BY w ORDER BY w LIMIT 2900
SETTINGS max_threads = 1, max_block_size = 1000, group_by_top_k_optimization_observation_rows = 20000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, log_queries = 1, log_comment = '05900_frozen'
FORMAT Null;

-- A key packed with another one, and a single 16-byte key, take the packed method, which keeps the count state.
SELECT 'packed_keys',
    (SELECT groupArray((u, h, c)) FROM (SELECT u, h, count() AS c FROM t_top_k_lc_count GROUP BY u, h ORDER BY u, h LIMIT 10))
    = (SELECT groupArray((u, h, c)) FROM (SELECT CAST(u AS UInt32) AS u, CAST(h AS UInt16) AS h, count() AS c FROM t_top_k_lc_count GROUP BY u, h ORDER BY u, h LIMIT 10
        SETTINGS max_rows_to_group_by = 1000000000));

SELECT 'packed_single_key',
    (SELECT groupArray((k, c)) FROM (SELECT toLowCardinality(toUInt128(n % 300)) AS k, count() AS c FROM t_top_k_lc_count GROUP BY k ORDER BY k LIMIT 10))
    = (SELECT groupArray((k, c)) FROM (SELECT toUInt128(n % 300) AS k, count() AS c FROM t_top_k_lc_count GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_rows_to_group_by = 1000000000));

-- Another aggregate next to count() keeps the count state.
SELECT 'count_and_sum',
    (SELECT groupArray((s, c, m)) FROM (SELECT s, count() AS c, sum(n) AS m FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10))
    = (SELECT groupArray((s, c, m)) FROM (SELECT CAST(s AS String) AS s, count() AS c, sum(n) AS m FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10
        SETTINGS max_rows_to_group_by = 1000000000));

-- The heap is used and skips rows.
SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10
SETTINGS max_threads = 1, log_queries = 1, log_comment = '05900_skipped' FORMAT Null;

-- A dictionary position is decided once, at its first row, and admitted with all its rows. In this block of six rows
-- `c` and `b` are admitted before `a` evicts them (LIMIT 1), so none of their three later rows is skipped; row by row
-- those three rows are skipped.
SELECT toLowCardinality(['c', 'b', 'a', 'c', 'b', 'c'][number + 1]) AS k, count() AS c FROM numbers(6) GROUP BY k ORDER BY k LIMIT 1
SETTINGS max_threads = 1, max_block_size = 65536, log_queries = 1, log_comment = '05900_positions' FORMAT Null;

SELECT 'plan', count() > 0 FROM (EXPLAIN actions = 1 SELECT s, count() AS c FROM t_top_k_lc_count GROUP BY s ORDER BY s LIMIT 10)
WHERE explain LIKE '%Top-K%';

SYSTEM FLUSH LOGS query_log;

SELECT 'skipped', ProfileEvents['AggregationTopKRowsSkipped'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05900_skipped' AND type = 'QueryFinish' AND event_date >= yesterday();

SELECT 'frozen_engaged', ProfileEvents['AggregationTopKHeapsFrozen'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05900_frozen' AND type = 'QueryFinish' AND event_date >= yesterday();

SELECT 'positions_decided_once', ProfileEvents['AggregationTopKKeysEvicted'], ProfileEvents['AggregationTopKRowsSkipped']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05900_positions' AND type = 'QueryFinish' AND event_date >= yesterday();

DROP TABLE t_top_k_lc_count;
