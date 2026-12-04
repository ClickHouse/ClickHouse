-- Tests that joins on a single LowCardinality key column produce the same results as the
-- equivalent join with the key materialized to its plain type. A non-nullable LowCardinality key
-- now uses a dictionary-aware hash map (low_cardinality_key*), so this guards that the dictionary
-- handling, the conditional key materialization, and the offset-based used-flags are all correct.
-- Each query prints 1 when the LowCardinality result equals the plain-type result for that join
-- kind; the per-row checksum is order-independent.

SET allow_suspicious_low_cardinality_types = 1;
-- The dictionary-aware map is a hash-join feature, and this test uses SEMI/ANTI joins that the
-- merge-based algorithms do not implement, so pin the algorithm (other settings stay randomized).
SET join_algorithm = 'hash';

DROP TABLE IF EXISTS lcj_l_lc;
DROP TABLE IF EXISTS lcj_r_lc;
DROP TABLE IF EXISTS lcj_l_pl;
DROP TABLE IF EXISTS lcj_r_pl;

-- The left side has more distinct keys than the right, so some keys are unmatched on each side
-- (exercises LEFT/RIGHT/FULL/SEMI/ANTI), and every key repeats many times (exercises the build-side
-- append and the probe-side dictionary deduplication).
CREATE TABLE lcj_l_lc (k LowCardinality(String), v UInt64) ENGINE = Memory;
CREATE TABLE lcj_r_lc (k LowCardinality(String), w UInt64) ENGINE = Memory;
CREATE TABLE lcj_l_pl (k String, v UInt64) ENGINE = Memory;
CREATE TABLE lcj_r_pl (k String, w UInt64) ENGINE = Memory;

INSERT INTO lcj_l_lc SELECT toString(number % 50), number FROM numbers(2000);
INSERT INTO lcj_r_lc SELECT toString(number % 40), number FROM numbers(1500);
INSERT INTO lcj_l_pl SELECT toString(number % 50), number FROM numbers(2000);
INSERT INTO lcj_r_pl SELECT toString(number % 40), number FROM numbers(1500);

SELECT 'all_inner',  (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_lc ALL INNER JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_pl ALL INNER JOIN lcj_r_pl USING (k));
-- ANY picks an unspecified matching row (build-order dependent under parallelism), so only the row
-- count is deterministic; the rigorous value checks are the ALL / SEMI / ANTI cases above and below.
SELECT 'any_inner',  (SELECT count() FROM lcj_l_lc ANY INNER JOIN lcj_r_lc USING (k)) = (SELECT count() FROM lcj_l_pl ANY INNER JOIN lcj_r_pl USING (k));
SELECT 'all_left',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_lc ALL LEFT JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_pl ALL LEFT JOIN lcj_r_pl USING (k));
SELECT 'any_left',   (SELECT count() FROM lcj_l_lc ANY LEFT JOIN lcj_r_lc USING (k)) = (SELECT count() FROM lcj_l_pl ANY LEFT JOIN lcj_r_pl USING (k));
SELECT 'all_right',  (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_lc ALL RIGHT JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_pl ALL RIGHT JOIN lcj_r_pl USING (k));
SELECT 'all_full',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_lc ALL FULL JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcj_l_pl ALL FULL JOIN lcj_r_pl USING (k));
SELECT 'semi_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcj_l_lc SEMI LEFT JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcj_l_pl SEMI LEFT JOIN lcj_r_pl USING (k));
SELECT 'anti_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcj_l_lc ANTI LEFT JOIN lcj_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcj_l_pl ANTI LEFT JOIN lcj_r_pl USING (k));

-- A single FixedString LowCardinality key also uses a dictionary-aware map.
DROP TABLE IF EXISTS lcj_fs_lc;
DROP TABLE IF EXISTS lcj_fs_pl;
CREATE TABLE lcj_fs_lc (k LowCardinality(FixedString(4)), v UInt64) ENGINE = Memory;
CREATE TABLE lcj_fs_pl (k FixedString(4), v UInt64) ENGINE = Memory;
INSERT INTO lcj_fs_lc SELECT toFixedString(leftPad(toString(number % 50), 4, '0'), 4), number FROM numbers(2000);
INSERT INTO lcj_fs_pl SELECT toFixedString(leftPad(toString(number % 50), 4, '0'), 4), number FROM numbers(2000);
SELECT 'fixedstring', (SELECT (count(), sum(l.v + r.v)) FROM lcj_fs_lc AS l ALL INNER JOIN lcj_fs_lc AS r USING (k)) = (SELECT (count(), sum(l.v + r.v)) FROM lcj_fs_pl AS l ALL INNER JOIN lcj_fs_pl AS r USING (k));

-- Numeric LowCardinality keys are intentionally not routed to a dictionary-aware map; they keep the
-- materialized key* path (which retains the FixedHashMap conversion and the runtime filter). This
-- guards that such a key still joins correctly.
DROP TABLE IF EXISTS lcj_u32_lc;
DROP TABLE IF EXISTS lcj_u32_pl;
CREATE TABLE lcj_u32_lc (k LowCardinality(UInt32), v UInt64) ENGINE = Memory;
CREATE TABLE lcj_u32_pl (k UInt32, v UInt64) ENGINE = Memory;
INSERT INTO lcj_u32_lc SELECT number % 50, number FROM numbers(2000);
INSERT INTO lcj_u32_pl SELECT number % 50, number FROM numbers(2000);
SELECT 'uint32', (SELECT (count(), sum(l.v + r.v)) FROM lcj_u32_lc AS l ALL INNER JOIN lcj_u32_lc AS r USING (k)) = (SELECT (count(), sum(l.v + r.v)) FROM lcj_u32_pl AS l ALL INNER JOIN lcj_u32_pl AS r USING (k));

-- LowCardinality(Nullable(T)) keeps the materialized fallback; verify it stays correct.
DROP TABLE IF EXISTS lcj_n_lc;
DROP TABLE IF EXISTS lcj_n_pl;
CREATE TABLE lcj_n_lc (k LowCardinality(Nullable(String)), v UInt64) ENGINE = Memory;
CREATE TABLE lcj_n_pl (k Nullable(String), v UInt64) ENGINE = Memory;
INSERT INTO lcj_n_lc SELECT if(number % 7 = 0, NULL, toString(number % 50)), number FROM numbers(2000);
INSERT INTO lcj_n_pl SELECT if(number % 7 = 0, NULL, toString(number % 50)), number FROM numbers(2000);
SELECT 'nullable_inner', (SELECT (count(), sum(l.v + r.v)) FROM lcj_n_lc AS l ALL INNER JOIN lcj_n_lc AS r USING (k)) = (SELECT (count(), sum(l.v + r.v)) FROM lcj_n_pl AS l ALL INNER JOIN lcj_n_pl AS r USING (k));
SELECT 'nullable_anti', (SELECT (count(), sum(cityHash64(ifNull(k, '<n>'))), sum(l.v)) FROM lcj_n_lc AS l ANTI LEFT JOIN lcj_n_lc AS r USING (k)) = (SELECT (count(), sum(cityHash64(ifNull(k, '<n>'))), sum(l.v)) FROM lcj_n_pl AS l ANTI LEFT JOIN lcj_n_pl AS r USING (k));

DROP TABLE lcj_l_lc;
DROP TABLE lcj_r_lc;
DROP TABLE lcj_l_pl;
DROP TABLE lcj_r_pl;
DROP TABLE lcj_fs_lc;
DROP TABLE lcj_fs_pl;
DROP TABLE lcj_u32_lc;
DROP TABLE lcj_u32_pl;
DROP TABLE lcj_n_lc;
DROP TABLE lcj_n_pl;

-- On the hash tables of the parallel layout, with a String right key and in ASOF joins, the probe looks a LowCardinality key
-- up once per dictionary value when the block repeats its values.
SET query_plan_join_swap_table = 0;

DROP TABLE IF EXISTS lcd_l_lc;
DROP TABLE IF EXISTS lcd_r_lc;
DROP TABLE IF EXISTS lcd_l_pl;
DROP TABLE IF EXISTS lcd_r_pl;
DROP TABLE IF EXISTS lcd_hc_lc;
DROP TABLE IF EXISTS lcd_hc_pl;
-- 300 left keys: the dictionary has more than 255 values, so its indexes take two bytes. Keys longer than 15 bytes are hashed
-- in the packed maps.
CREATE TABLE lcd_l_lc (k LowCardinality(String), v UInt64) ENGINE = Memory;
CREATE TABLE lcd_r_lc (k LowCardinality(String), w UInt64) ENGINE = Memory;
CREATE TABLE lcd_l_pl (k String, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_r_pl (k String, w UInt64) ENGINE = Memory;
CREATE TABLE lcd_hc_lc (k LowCardinality(String), v UInt64) ENGINE = Memory;
CREATE TABLE lcd_hc_pl (k String, v UInt64) ENGINE = Memory;
INSERT INTO lcd_l_lc SELECT concat('a_rather_long_join_key_', toString(number % 300)), number FROM numbers(3000);
INSERT INTO lcd_r_lc SELECT concat('a_rather_long_join_key_', toString(number % 250)), number FROM numbers(2500);
INSERT INTO lcd_l_pl SELECT concat('a_rather_long_join_key_', toString(number % 300)), number FROM numbers(3000);
INSERT INTO lcd_r_pl SELECT concat('a_rather_long_join_key_', toString(number % 250)), number FROM numbers(2500);
-- Every key distinct: fewer than two rows per dictionary value, so the probe keeps the search per row.
INSERT INTO lcd_hc_lc SELECT concat('a_rather_long_join_key_', toString(number)), number FROM numbers(3000);
INSERT INTO lcd_hc_pl SELECT concat('a_rather_long_join_key_', toString(number)), number FROM numbers(3000);

-- A: both keys LowCardinality, parallel layout, exact keys.
SET hash_join_layout = 'parallel', enable_packed_string_keys_in_hash_join = 0;
SELECT 'par_all_inner',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
SELECT 'par_any_inner',  (SELECT (count(), sum(v)) FROM lcd_l_lc ANY INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(v)) FROM lcd_l_pl ANY INNER JOIN lcd_r_pl USING (k));
SELECT 'par_all_left',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_any_left',   (SELECT (count(), sum(v)) FROM lcd_l_lc ANY LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(v)) FROM lcd_l_pl ANY LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_semi_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_lc SEMI LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_pl SEMI LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_anti_left',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_lc ANTI LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_pl ANTI LEFT JOIN lcd_r_pl USING (k));
SELECT 'par_all_right',  (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_any_right',  (SELECT (count(), sum(w)) FROM lcd_l_lc ANY RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(w)) FROM lcd_l_pl ANY RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_semi_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_lc SEMI RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_pl SEMI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_anti_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_lc ANTI RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_pl ANTI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'par_all_full',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL FULL JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL FULL JOIN lcd_r_pl USING (k));

-- B: packed keys.
SET enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;
SELECT 'packed_all_inner', (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
SELECT 'packed_all_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k));
SELECT 'packed_anti_left', (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_lc ANTI LEFT JOIN lcd_r_lc USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v)) FROM lcd_l_pl ANTI LEFT JOIN lcd_r_pl USING (k));

-- C: only the left key LowCardinality, serial layout.
SET hash_join_layout = 'serial', enable_packed_string_keys_in_hash_join = 0;
SELECT 'ser_left_lc_all_inner',  (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_pl USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k));
SELECT 'ser_left_lc_any_left',   (SELECT (count(), sum(v)) FROM lcd_l_lc ANY LEFT JOIN lcd_r_pl USING (k)) = (SELECT (count(), sum(v)) FROM lcd_l_pl ANY LEFT JOIN lcd_r_pl USING (k));
SELECT 'ser_left_lc_semi_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_lc SEMI RIGHT JOIN lcd_r_pl USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_pl SEMI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'ser_left_lc_anti_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_lc ANTI RIGHT JOIN lcd_r_pl USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(w)) FROM lcd_l_pl ANTI RIGHT JOIN lcd_r_pl USING (k));
SELECT 'ser_left_lc_all_full',   (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL FULL JOIN lcd_r_pl USING (k)) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL FULL JOIN lcd_r_pl USING (k));

-- D: FixedString, parallel layout (the existing lcj_fs_* tables are dropped above, so new ones).
SET hash_join_layout = 'parallel';
DROP TABLE IF EXISTS lcd_fs_lc;
DROP TABLE IF EXISTS lcd_fs_pl;
CREATE TABLE lcd_fs_lc (k LowCardinality(FixedString(4)), v UInt64) ENGINE = Memory;
CREATE TABLE lcd_fs_pl (k FixedString(4), v UInt64) ENGINE = Memory;
INSERT INTO lcd_fs_lc SELECT toFixedString(leftPad(toString(number % 50), 4, '0'), 4), number FROM numbers(2000);
INSERT INTO lcd_fs_pl SELECT toFixedString(leftPad(toString(number % 50), 4, '0'), 4), number FROM numbers(2000);
SELECT 'par_fixedstring_inner', (SELECT (count(), sum(l.v + r.v)) FROM lcd_fs_lc AS l ALL INNER JOIN lcd_fs_lc AS r USING (k)) = (SELECT (count(), sum(l.v + r.v)) FROM lcd_fs_pl AS l ALL INNER JOIN lcd_fs_pl AS r USING (k));
SELECT 'par_fixedstring_full',  (SELECT (count(), sum(l.v + r.v)) FROM lcd_fs_lc AS l ALL FULL JOIN lcd_fs_lc AS r USING (k)) = (SELECT (count(), sum(l.v + r.v)) FROM lcd_fs_pl AS l ALL FULL JOIN lcd_fs_pl AS r USING (k));

-- E: ASOF. The right times are distinct, so each left row has one closest match.
DROP TABLE IF EXISTS lcd_asof_l_lc;
DROP TABLE IF EXISTS lcd_asof_r_lc;
DROP TABLE IF EXISTS lcd_asof_l_pl;
DROP TABLE IF EXISTS lcd_asof_r_pl;
CREATE TABLE lcd_asof_l_lc (s LowCardinality(String), t UInt32, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_r_lc (s LowCardinality(String), t UInt32, w UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_l_pl (s String, t UInt32, v UInt64) ENGINE = Memory;
CREATE TABLE lcd_asof_r_pl (s String, t UInt32, w UInt64) ENGINE = Memory;
INSERT INTO lcd_asof_l_lc SELECT toString(number % 40), (number * 3) % 5000, number FROM numbers(2000);
INSERT INTO lcd_asof_r_lc SELECT toString(number % 30), number, number FROM numbers(1500);
INSERT INTO lcd_asof_l_pl SELECT toString(number % 40), (number * 3) % 5000, number FROM numbers(2000);
INSERT INTO lcd_asof_r_pl SELECT toString(number % 30), number, number FROM numbers(1500);
SELECT 'par_asof_inner', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SELECT 'par_asof_left',  (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF LEFT JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SET hash_join_layout = 'serial';
SELECT 'ser_asof_inner', (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);
SELECT 'ser_asof_left',  (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_lc AS l ASOF LEFT JOIN lcd_asof_r_lc AS r ON l.s = r.s AND l.t >= r.t) = (SELECT (count(), sum(cityHash64(toString(l.s), l.t, r.t)), sum(w)) FROM lcd_asof_l_pl AS l ASOF LEFT JOIN lcd_asof_r_pl AS r ON l.s = r.s AND l.t >= r.t);

-- F: rows that an ON condition on the left table skips, a block probed in several calls, join_use_nulls.
SET hash_join_layout = 'parallel';
SELECT 'par_skipped_rows', (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k AND l.v % 3 = 0) = (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k AND l.v % 3 = 0);
SELECT 'par_row_limit_inner', (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_lc ALL INNER JOIN lcd_r_lc USING (k) SETTINGS max_joined_block_size_rows = 37) = (SELECT (count(), sum(cityHash64(toString(k))), sum(v), sum(w)) FROM lcd_l_pl ALL INNER JOIN lcd_r_pl USING (k) SETTINGS max_joined_block_size_rows = 37);
SELECT 'par_row_limit_right', (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_lc ALL RIGHT JOIN lcd_r_lc USING (k) SETTINGS max_joined_block_size_rows = 37) = (SELECT (count(), sum(cityHash64(toString(k))), sum(ifNull(v, 0)), sum(ifNull(w, 0))) FROM lcd_l_pl ALL RIGHT JOIN lcd_r_pl USING (k) SETTINGS max_joined_block_size_rows = 37);
SELECT 'par_join_use_nulls', (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(ifNull(r.w, 0)), countIf(r.w IS NULL)) FROM lcd_l_lc AS l ALL LEFT JOIN lcd_r_lc AS r ON l.k = r.k SETTINGS join_use_nulls = 1) = (SELECT (count(), sum(cityHash64(toString(l.k))), sum(l.v), sum(ifNull(r.w, 0)), countIf(r.w IS NULL)) FROM lcd_l_pl AS l ALL LEFT JOIN lcd_r_pl AS r ON l.k = r.k SETTINGS join_use_nulls = 1);

-- G: joins that keep the search per row: a condition on both tables, OR, keys that do not repeat.
SELECT 'par_mixed_on', (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL INNER JOIN lcd_r_lc AS r ON l.k = r.k AND l.v < r.w) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL INNER JOIN lcd_r_pl AS r ON l.k = r.k AND l.v < r.w);
SELECT 'par_or',       (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_lc AS l ALL INNER JOIN lcd_r_lc AS r ON l.k = r.k OR l.v = r.w) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_l_pl AS l ALL INNER JOIN lcd_r_pl AS r ON l.k = r.k OR l.v = r.w);
SELECT 'par_distinct_keys', (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_hc_lc AS l ALL INNER JOIN lcd_r_lc AS r USING (k)) = (SELECT (count(), sum(l.v), sum(r.w)) FROM lcd_hc_pl AS l ALL INNER JOIN lcd_r_pl AS r USING (k));

DROP TABLE lcd_l_lc;
DROP TABLE lcd_r_lc;
DROP TABLE lcd_l_pl;
DROP TABLE lcd_r_pl;
DROP TABLE lcd_hc_lc;
DROP TABLE lcd_hc_pl;
DROP TABLE lcd_fs_lc;
DROP TABLE lcd_fs_pl;
DROP TABLE lcd_asof_l_lc;
DROP TABLE lcd_asof_r_lc;
DROP TABLE lcd_asof_l_pl;
DROP TABLE lcd_asof_r_pl;
