-- Random settings limits: query_plan_merge_filters=(1, None)
-- A multi-step PREWHERE on a Memory table merges the mask of each step into the mask of the stored block. The results
-- must be the same as with a single step and as with WHERE.

SET enable_multiple_prewhere_read_steps = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_steps;
DROP TABLE IF EXISTS t_steps_compressed;

CREATE TABLE t_steps (a UInt32, b UInt32, c Nullable(UInt32), d UInt8, s String, e UInt64) ENGINE = Memory;
INSERT INTO t_steps SELECT
    cityHash64(number, 1) % 100, cityHash64(number, 2) % 100, if(number % 7 = 0, NULL, cityHash64(number, 3) % 100),
    number % 3 = 0, if(number % 5 = 0, 'x' || toString(number), toString(number % 1000)), number
FROM numbers(300000) SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536;

CREATE TABLE t_steps_compressed AS t_steps ENGINE = Memory SETTINGS compress = true;
INSERT INTO t_steps_compressed SELECT * FROM t_steps;

-- Steps that keep most rows, a Nullable condition and a condition used as a column.
SELECT 'most', count(), sum(e), sum(a), sum(c) FROM t_steps WHERE a < 90 AND b < 90 AND c < 90 AND d;
SELECT 'most', count(), sum(e), sum(a), sum(c) FROM t_steps WHERE a < 90 AND b < 90 AND c < 90 AND d SETTINGS enable_multiple_prewhere_read_steps = 0;
SELECT 'most', count(), sum(e), sum(a), sum(c) FROM t_steps WHERE a < 90 AND b < 90 AND c < 90 AND d SETTINGS optimize_move_to_prewhere = 0;
SELECT 'most compressed', count(), sum(e), sum(a), sum(c) FROM t_steps_compressed WHERE a < 90 AND b < 90 AND c < 90 AND d;

SELECT 'half', count(), sum(e), groupBitXor(cityHash64(a, b, c, s)) FROM t_steps WHERE a < 50 AND b >= 50 AND c < 50;
SELECT 'half', count(), sum(e), groupBitXor(cityHash64(a, b, c, s)) FROM t_steps WHERE a < 50 AND b >= 50 AND c < 50 SETTINGS enable_multiple_prewhere_read_steps = 0;

-- A selective first step, then steps that keep most rows.
SELECT 'selective', count(), sum(e), groupBitXor(cityHash64(a, b, c, s)) FROM t_steps WHERE a = 7 AND b < 90 AND c < 90;
SELECT 'selective', count(), sum(e), groupBitXor(cityHash64(a, b, c, s)) FROM t_steps WHERE a = 7 AND b < 90 AND c < 90 SETTINGS enable_multiple_prewhere_read_steps = 0;

-- The columns of the conditions are also in the result.
SELECT 'columns', a, b, c, d, e FROM t_steps PREWHERE a < 95 AND b < 95 AND d WHERE e % 1000 = 1 ORDER BY e LIMIT 5;
SELECT 'columns', a, b, c, d, e FROM t_steps PREWHERE a < 95 AND b < 95 AND d WHERE e % 1000 = 1 ORDER BY e LIMIT 5 SETTINGS enable_multiple_prewhere_read_steps = 0;

-- A condition that throws on the rows rejected by the previous step must never see them.
SELECT 'throwing', count(), sum(toUInt32(s)) FROM t_steps WHERE NOT startsWith(s, 'x') AND toUInt32(s) < 900;
SELECT 'throwing', count(), sum(toUInt32(s)) FROM t_steps WHERE NOT startsWith(s, 'x') AND a < 95 AND toUInt32(s) < 900;
SELECT 'throwing compressed', count(), sum(toUInt32(s)) FROM t_steps_compressed WHERE NOT startsWith(s, 'x') AND a < 95 AND toUInt32(s) < 900;

DROP TABLE t_steps;
DROP TABLE t_steps_compressed;
