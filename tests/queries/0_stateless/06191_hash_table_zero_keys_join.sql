-- The hash tables of hash joins keep the zero key in their buffer like any other key and remember its position.
-- Every key below includes 0 (or ''). The `amac` queries take the AMAC lookup at any table size.

SET join_use_nulls = 0;
SET query_plan_join_swap_table = 'false';
SET enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0;

DROP TABLE IF EXISTS l_zero_keys;
DROP TABLE IF EXISTS r_all_zero_keys;
DROP TABLE IF EXISTS r_one_zero_keys;
-- The right keys span more than 2^18, so the joins keep their hash tables instead of an array indexed by the key.
CREATE TABLE r_all_zero_keys (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO r_all_zero_keys SELECT number * 1000, number FROM numbers(1000);
INSERT INTO r_all_zero_keys VALUES (0, 1000), (0, 2000);
CREATE TABLE r_one_zero_keys (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO r_one_zero_keys SELECT number * 1000, number FROM numbers(1000);
CREATE TABLE l_zero_keys (k UInt64) ENGINE = Memory;
INSERT INTO l_zero_keys SELECT if(number % 4 = 0, 0, number * 1000) FROM numbers(2000);

SELECT '-- JOIN, UInt64';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'INNER ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'RIGHT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'FULL ALL', 'serial amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', enable_amac_in_hash_join = 'on';
SELECT 'FULL ALL', 'parallel amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, enable_amac_in_hash_join = 'on';
SELECT 'LEFT ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ANY', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ANY', 'serial amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', enable_amac_in_hash_join = 'on';
SELECT 'LEFT ANY', 'parallel amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, enable_amac_in_hash_join = 'on';
SELECT 'INNER ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT SEMI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT SEMI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ANTI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ANTI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT SEMI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT SEMI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ANTI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ANTI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT '-- JOIN, UInt32';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT '-- JOIN, keys128';
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND intDiv(l.k, 1000) = intDiv(r.k, 1000)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND intDiv(l.k, 1000) = intDiv(r.k, 1000)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND intDiv(l.k, 1000) = intDiv(r.k, 1000)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', enable_amac_in_hash_join = 'on';
SELECT 'FULL ALL', 'parallel amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND intDiv(l.k, 1000) = intDiv(r.k, 1000)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, enable_amac_in_hash_join = 'on';
SELECT '-- JOIN, String';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', enable_amac_in_hash_join = 'on';
SELECT 'FULL ALL', 'parallel amac', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, enable_amac_in_hash_join = 'on';

DROP TABLE IF EXISTS ra_zero_keys;
DROP TABLE IF EXISTS la_zero_keys;
CREATE TABLE ra_zero_keys (k UInt64, t UInt64, v UInt64) ENGINE = Memory;
INSERT INTO ra_zero_keys SELECT intDiv(number, 3) * 1000, (number % 3) * 10, number FROM numbers(3000);
CREATE TABLE la_zero_keys (k UInt64, t UInt64) ENGINE = Memory;
INSERT INTO la_zero_keys SELECT if(number % 4 = 0, 0, number * 1000), 15 FROM numbers(2000);

SELECT '-- JOIN, ASOF';
SELECT 'ASOF', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'hash';
SELECT 'ASOF', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ASOF', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l LEFT ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'hash';
SELECT 'LEFT ASOF', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l LEFT ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'full_sorting_merge';

DROP TABLE l_zero_keys;
DROP TABLE r_all_zero_keys;
DROP TABLE r_one_zero_keys;
DROP TABLE la_zero_keys;
DROP TABLE ra_zero_keys;
