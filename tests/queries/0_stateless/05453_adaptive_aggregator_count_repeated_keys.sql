-- Exact results of a lone `count()` GROUP BY over fixed-width keys that repeat on consecutive rows, compared
-- with `EXCEPT ALL` in both directions against the aggregation without the adaptive aggregator. The tables
-- freeze at 128 keys, so most rows of every cell are counted by the frozen tables or staged as new keys.
-- Every cell prints 0.

-- The free-memory cap of the thread count is off, so the queries keep their four streams on a loaded server.
SET max_threads = 4;
SET max_threads_min_free_memory_per_thread = 0;
SET max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 128;
SET adaptive_aggregator_disable_thaw = 1;
SET group_by_two_level_threshold = 10000000;
SET group_by_two_level_threshold_bytes = 500000000;
SET collect_hash_table_stats_during_aggregation = 0;

-- Runs of 3 rows of a number key, every key new after the freeze; neighbouring keys differ only in their high bytes.
SELECT 'UInt64 runs';
SELECT count() FROM
(
    (SELECT * FROM (SELECT bitShiftLeft(intDiv(number, 3), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(intDiv(number, 3), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT * FROM (SELECT bitShiftLeft(intDiv(number, 3), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(intDiv(number, 3), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
);

-- Runs of 4 rows: three of four runs repeat one of 48 keys counted before the freeze.
SELECT 'UInt64 runs of frequent and new keys';
SELECT count() FROM
(
    (SELECT * FROM (WITH intDiv(number, 4) AS r SELECT bitShiftLeft(if(r % 4 = 3, 1000000 + r, r % 64), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 4) AS r SELECT bitShiftLeft(if(r % 4 = 3, 1000000 + r, r % 64), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT * FROM (WITH intDiv(number, 4) AS r SELECT bitShiftLeft(if(r % 4 = 3, 1000000 + r, r % 64), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 4) AS r SELECT bitShiftLeft(if(r % 4 = 3, 1000000 + r, r % 64), 32) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
);

-- Runs of (NULL, b) next to runs of (0, b), and runs of (NULL, b) or (0, b) next to runs of the same first key with another b.
SELECT 'Nullable key pairs';
SELECT count() FROM
(
    (SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 4 IN (0, 3), NULL, toUInt32(0)) AS a, toNullable(toUInt32(intDiv(r, 4) * 2 + (r % 4 >= 2))) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 4 IN (0, 3), NULL, toUInt32(0)) AS a, toNullable(toUInt32(intDiv(r, 4) * 2 + (r % 4 >= 2))) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 4 IN (0, 3), NULL, toUInt32(0)) AS a, toNullable(toUInt32(intDiv(r, 4) * 2 + (r % 4 >= 2))) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 4 IN (0, 3), NULL, toUInt32(0)) AS a, toNullable(toUInt32(intDiv(r, 4) * 2 + (r % 4 >= 2))) AS b, count() AS c FROM numbers_mt(300000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 0))
);

-- A single Nullable key, whose NULL goes to a slot of its own without a comparison: runs of (0, NULL, 0), where
-- the NULL row's nested value is the key of its neighbours, next to runs of keys that are new after the freeze.
SELECT 'Nullable key runs around NULL rows';
SELECT count() FROM
(
    (SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 2 = 1, if(number % 3 = 1, NULL, 0), r) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 2 = 1, if(number % 3 = 1, NULL, 0), r) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 2 = 1, if(number % 3 = 1, NULL, 0), r) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT * FROM (WITH intDiv(number, 3) AS r SELECT if(r % 2 = 1, if(number % 3 = 1, NULL, 0), r) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
);

-- Neighbouring runs share the first key.
SELECT 'Three number keys';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 3000) AS a, intDiv(number, 3) AS b, intDiv(number, 3) % 7 AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 3000) AS a, intDiv(number, 3) AS b, intDiv(number, 3) % 7 AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 3000) AS a, intDiv(number, 3) AS b, intDiv(number, 3) % 7 AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 3000) AS a, intDiv(number, 3) AS b, intDiv(number, 3) % 7 AS d, count() AS c FROM numbers_mt(300000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 0))
);

-- Runs of 0, -0 and NaN next to each other and to new keys; compared by their bits.
SELECT 'Float64 runs with zeros of both signs and NaN';
SELECT count() FROM
(
    (SELECT reinterpretAsUInt64(k), c FROM (WITH intDiv(number, 3) AS r SELECT multiIf(r % 4 = 0, 0., r % 4 = 1, -0., r % 4 = 2, nan, r / 7) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0)
     EXCEPT ALL
     SELECT reinterpretAsUInt64(k), c FROM (WITH intDiv(number, 3) AS r SELECT multiIf(r % 4 = 0, 0., r % 4 = 1, -0., r % 4 = 2, nan, r / 7) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1))
    UNION ALL
    (SELECT reinterpretAsUInt64(k), c FROM (WITH intDiv(number, 3) AS r SELECT multiIf(r % 4 = 0, 0., r % 4 = 1, -0., r % 4 = 2, nan, r / 7) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1)
     EXCEPT ALL
     SELECT reinterpretAsUInt64(k), c FROM (WITH intDiv(number, 3) AS r SELECT multiIf(r % 4 = 0, 0., r % 4 = 1, -0., r % 4 = 2, nan, r / 7) AS k, count() AS c FROM numbers_mt(300000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
);
