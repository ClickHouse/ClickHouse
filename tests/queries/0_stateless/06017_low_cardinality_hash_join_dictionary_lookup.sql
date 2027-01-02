-- Joins on a single LowCardinality(String) key where the probe looks the key up once per dictionary value: each query prints 1
-- when the result equals the same join on String keys.

SET join_algorithm = 'hash';
SET query_plan_join_swap_table = 0;
-- With AMAC, the probe looks a key up once per dictionary value only if a value has more rows (part F).
SET enable_amac_in_hash_join = 'off';

DROP TABLE IF EXISTS lcd_l_lc;
DROP TABLE IF EXISTS lcd_r_lc;
DROP TABLE IF EXISTS lcd_l_pl;
DROP TABLE IF EXISTS lcd_r_pl;
DROP TABLE IF EXISTS lcd_hc_lc;
DROP TABLE IF EXISTS lcd_hc_pl;
-- 300 left keys in two blocks of 10,000 and 3,000 rows. The first block takes three search batches and its keys 200 to 299
-- first occur in the second one, so a wrong search there changes even the joins that return one row per key. The dictionary
-- has more than 255 values, so its indexes take two bytes. Keys longer than 15 bytes are hashed in the packed maps. `kv` and
-- `kw` are the same for all rows of a key: an ANY join picks an unspecified matching row.
CREATE TABLE lcd_l_lc (k LowCardinality(String), v UInt64, kv UInt64) ENGINE = Memory;
CREATE TABLE lcd_r_lc (k LowCardinality(String), w UInt64, kw UInt64) ENGINE = Memory;
CREATE TABLE lcd_l_pl (k String, v UInt64, kv UInt64) ENGINE = Memory;
CREATE TABLE lcd_r_pl (k String, w UInt64, kw UInt64) ENGINE = Memory;
CREATE TABLE lcd_hc_lc (k LowCardinality(String), v UInt64) ENGINE = Memory;
CREATE TABLE lcd_hc_pl (k String, v UInt64) ENGINE = Memory;
INSERT INTO lcd_l_lc SELECT concat('a_rather_long_join_key_', toString(x)), number, x + 1 FROM (SELECT number, if(number < 4000, intHash32(number) % 200, intHash32(number) % 300) AS x FROM numbers(10000));
INSERT INTO lcd_l_lc SELECT concat('a_rather_long_join_key_', toString((intHash32(number) + 7) % 300)), number + 10000, (intHash32(number) + 7) % 300 + 1 FROM numbers(3000);
INSERT INTO lcd_r_lc SELECT concat('a_rather_long_join_key_', toString(number % 250)), number, number % 250 + 1 FROM numbers(2500);
INSERT INTO lcd_l_pl SELECT concat('a_rather_long_join_key_', toString(x)), number, x + 1 FROM (SELECT number, if(number < 4000, intHash32(number) % 200, intHash32(number) % 300) AS x FROM numbers(10000));
INSERT INTO lcd_l_pl SELECT concat('a_rather_long_join_key_', toString((intHash32(number) + 7) % 300)), number + 10000, (intHash32(number) + 7) % 300 + 1 FROM numbers(3000);
INSERT INTO lcd_r_pl SELECT concat('a_rather_long_join_key_', toString(number % 250)), number, number % 250 + 1 FROM numbers(2500);
-- Every key distinct: fewer than two rows per dictionary value, so the probe keeps the search per row.
INSERT INTO lcd_hc_lc SELECT concat('a_rather_long_join_key_', toString(number)), number FROM numbers(3000);
INSERT INTO lcd_hc_pl SELECT concat('a_rather_long_join_key_', toString(number)), number FROM numbers(3000);

-- A: parallel layout, exact keys. Without `enable_join_runtime_filters = 0`, the filter drops the left rows that ANTI LEFT
-- would not return, so the block would have fewer than two rows per dictionary value.
SET hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0;
SELECT 'par_all_inner',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
-- ANY INNER and the RIGHT ANY, SEMI and ANTI joins return one row per key or per right row, so they read the first block only:
-- the second block holds every key and would hide a wrong search of the first.
SELECT 'par_any_inner',  (SELECT (count(), sum(kv), sum(kw), sum(cityHash64(toString(k), kw))) FROM (SELECT * FROM lcd_l_lc WHERE v < 10000) ANY INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(kv), sum(kw), sum(cityHash64(toString(k), kw))) FROM (SELECT * FROM lcd_l_pl WHERE v < 10000) ANY INNER JOIN lcd_r_pl USING (k));
SELECT 'par_all_left',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_any_left',   (SELECT (count(), sum(kv), sum(kw)) FROM lcd_l_lc ANY LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(kv), sum(kw)) FROM lcd_l_pl ANY LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_semi_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(cityHash64(toString(k), v, kw))) FROM lcd_l_lc SEMI LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(cityHash64(toString(k), v, kw))) FROM lcd_l_pl SEMI LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_anti_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_lc ANTI LEFT JOIN lcd_r_lc USING (k) SETTINGS enable_join_runtime_filters = 0) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_pl ANTI LEFT JOIN lcd_r_pl USING (k) SETTINGS enable_join_runtime_filters = 0);
SELECT 'par_all_right',  (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_any_right',  (SELECT (count(), sum(kv), sum(kw), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_lc WHERE v < 10000) ANY RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(kv), sum(kw), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_pl WHERE v < 10000) ANY RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_semi_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_lc WHERE v < 10000) SEMI RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_pl WHERE v < 10000) SEMI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_anti_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_lc WHERE v < 10000) ANTI RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w), sum(cityHash64(kv, toString(k), w))) FROM (SELECT * FROM lcd_l_pl WHERE v < 10000) ANTI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_all_full',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL FULL JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL FULL JOIN lcd_r_pl USING (k));

-- B: packed keys.
SET enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;
SELECT 'packed_all_inner', (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
SELECT 'packed_all_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k));
SELECT 'packed_anti_left', (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_lc ANTI LEFT JOIN lcd_r_lc USING (k) SETTINGS enable_join_runtime_filters = 0) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_pl ANTI LEFT JOIN lcd_r_pl USING (k) SETTINGS enable_join_runtime_filters = 0);
SELECT 'packed_skipped_rows', (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k AND l.v % 3 = 0) = (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k AND l.v % 3 = 0);

-- C: 40 left keys, so the indexes take one byte, and ASOF joins. The right times are distinct, so each left row has one closest
-- match.
SET hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0;
DROP TABLE IF EXISTS lcd_asof_l_lc;
DROP TABLE IF EXISTS lcd_asof_r_lc;
DROP TABLE IF EXISTS lcd_asof_l_pl;
DROP TABLE IF EXISTS lcd_asof_r_pl;
CREATE TABLE lcd_asof_l_lc (s LowCardinality(String), t UInt32, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_r_lc (s LowCardinality(String), t UInt32, w UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_l_pl (s String, t UInt32, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_r_pl (s String, t UInt32, w UInt64) ENGINE = Memory;
INSERT INTO lcd_asof_l_lc SELECT toString(intHash32(number) % 40), (number * 3) % 5000, number FROM numbers(10000);
INSERT INTO lcd_asof_r_lc SELECT toString(number % 30), number, number FROM numbers(1500);
INSERT INTO lcd_asof_l_pl SELECT toString(intHash32(number) % 40), (number * 3) % 5000, number FROM numbers(10000);
INSERT INTO lcd_asof_r_pl SELECT toString(number % 30), number, number FROM numbers(1500);
SELECT 'par_all_inner_u8', (SELECT (count(), sum(cityHash64(toString(l.s))), sum(l.v), sum(r.w)) FROM lcd_asof_l_lc AS l ALL INNER JOIN lcd_asof_r_lc AS r ON l.s = r.s) = (SELECT (count(), sum(cityHash64(toString(l.s))), sum(l.v), sum(r.w)) FROM lcd_asof_l_pl AS l ALL INNER JOIN lcd_asof_r_pl AS r ON l.s = r.s);
SELECT 'par_asof_inner', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SELECT 'par_asof_left',  (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF LEFT JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SET enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;
SELECT 'par_asof_packed', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SET hash_join_layout = 'serial', enable_packed_string_keys_in_hash_join = 0;
SELECT 'ser_asof_inner', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SELECT 'ser_asof_left',  (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF LEFT JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SET enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;
SELECT 'ser_asof_packed', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);

-- D: rows that an ON condition on the left table skips, output split by the row limit, join_use_nulls.
SET hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0;
SELECT 'par_skipped_rows', (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k AND l.v % 3 = 0) = (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k AND l.v % 3 = 0);
SELECT 'par_row_limit_inner', (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k) SETTINGS max_joined_block_size_rows = 37) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k) SETTINGS max_joined_block_size_rows = 37);
SELECT 'par_row_limit_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k) SETTINGS max_joined_block_size_rows = 37) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k) SETTINGS max_joined_block_size_rows = 37);
SELECT 'par_join_use_nulls', (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(ifNull(r.w, 0)), countIf(r.w IS NULL)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k SETTINGS join_use_nulls = 1) = (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(ifNull(r.w, 0)), countIf(r.w IS NULL)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k SETTINGS join_use_nulls = 1);

-- E: joins that keep the search per row: a condition on both tables inside the join (an outer join; an INNER join applies it
-- after the join), OR, keys that do not repeat.
SELECT 'par_mixed_on', (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k AND l.v < r.w) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k AND l.v < r.w);
SELECT 'par_or',       (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL INNER JOIN lcd_r_lc AS r ON l.k = r.k OR l.v = r.w) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL INNER JOIN lcd_r_pl AS r ON l.k = r.k OR l.v = r.w);
SELECT 'par_distinct_keys', (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_hc_lc AS l ALL INNER JOIN lcd_r_lc AS r USING (k)) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_hc_pl AS l ALL INNER JOIN lcd_r_pl AS r USING (k));

-- F: with AMAC, the probe looks a key up once per dictionary value from 32 rows per value.
SET enable_amac_in_hash_join = 'on', enable_join_runtime_filters = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SELECT 'amac_all_inner', (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
-- 10 rows per value: AMAC probes all 3,000 left rows.
SELECT 'amac_few_rows_per_value', count(), sum(v), sum(w) FROM (SELECT * FROM lcd_l_lc WHERE v >= 10000) ALL INNER JOIN lcd_r_lc USING (k) SETTINGS log_comment = 'dictionary lookup|few_rows_per_value';
-- 1,000 rows per value: AMAC probes no row, so every join kind uses the search by dictionary.
DROP TABLE IF EXISTS lcd_two_keys;
CREATE TABLE lcd_two_keys (s LowCardinality(String), t UInt32, v UInt64) ENGINE = Memory;
INSERT INTO lcd_two_keys SELECT toString(number % 2 * 35), number, number FROM numbers(2000);
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ALL INNER JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|all_inner';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ANY INNER JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|any_inner';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ALL LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|all_left';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ANY LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|any_left';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l SEMI LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|semi_left';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ANTI LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|anti_left';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ALL RIGHT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|all_right';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ANY RIGHT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|any_right';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l SEMI RIGHT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|semi_right';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ANTI RIGHT JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|anti_right';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ALL FULL JOIN lcd_asof_r_lc AS r ON l.s = r.s FORMAT Null SETTINGS log_comment = 'dictionary lookup|all_full';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t FORMAT Null SETTINGS log_comment = 'dictionary lookup|asof';
SELECT sum(l.v), sum(r.w) FROM lcd_two_keys AS l ASOF LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t FORMAT Null SETTINGS log_comment = 'dictionary lookup|asof_left';
SYSTEM FLUSH LOGS query_log;
SELECT 'amac_rows', splitByChar('|', log_comment)[2], ProfileEvents['JoinProbeAmacRows'] FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'dictionary lookup|%'
ORDER BY event_time_microseconds;
SET enable_amac_in_hash_join = 'off';

DROP TABLE lcd_two_keys;
DROP TABLE lcd_l_lc;
DROP TABLE lcd_r_lc;
DROP TABLE lcd_l_pl;
DROP TABLE lcd_r_pl;
DROP TABLE lcd_hc_lc;
DROP TABLE lcd_hc_pl;
DROP TABLE lcd_asof_l_lc;
DROP TABLE lcd_asof_r_lc;
DROP TABLE lcd_asof_l_pl;
DROP TABLE lcd_asof_r_pl;

-- The probe does not convert the key column of the block to String: that would take about 128 MB of the 30 MB limit.
DROP TABLE IF EXISTS lcd_mem_l;
DROP TABLE IF EXISTS lcd_mem_r;
CREATE TABLE lcd_mem_l (k LowCardinality(String), t UInt32, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_mem_r (k LowCardinality(String), t UInt32, w UInt64) ENGINE = Memory;
INSERT INTO lcd_mem_l SELECT toLowCardinality(materialize(concat(repeat('x', 65536), toString(number % 2)))), number, number FROM numbers(2000);
INSERT INTO lcd_mem_r SELECT toLowCardinality(materialize(concat(repeat('x', 65536), toString(number % 2)))), number, number FROM numbers(4);
SELECT 'mem_parallel', count(), sum(l.v), sum(r.w) FROM lcd_mem_l AS l ALL INNER JOIN lcd_mem_r AS r ON l.k = r.k SETTINGS hash_join_layout = 'parallel', max_memory_usage = 30000000;
SELECT 'mem_asof', count(), sum(l.v), sum(r.w) FROM lcd_mem_l AS l ASOF JOIN lcd_mem_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS hash_join_layout = 'serial', max_memory_usage = 30000000;
SELECT 'mem_parallel_packed', count(), sum(l.v), sum(r.w) FROM lcd_mem_l AS l ALL INNER JOIN lcd_mem_r AS r ON l.k = r.k SETTINGS hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0, max_memory_usage = 30000000;
SELECT 'mem_asof_packed', count(), sum(l.v), sum(r.w) FROM lcd_mem_l AS l ASOF JOIN lcd_mem_r AS r ON l.k = r.k AND l.t >= r.t SETTINGS hash_join_layout = 'serial', enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0, max_memory_usage = 30000000;
SELECT 'mem_parallel_amac', count(), sum(l.v), sum(r.w) FROM lcd_mem_l AS l ALL INNER JOIN lcd_mem_r AS r ON l.k = r.k SETTINGS hash_join_layout = 'parallel', enable_amac_in_hash_join = 'on', max_memory_usage = 30000000;
DROP TABLE lcd_mem_l;
DROP TABLE lcd_mem_r;
