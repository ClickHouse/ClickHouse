-- Nullable and LowCardinality(Nullable) keys in the methods of fixed-width keys and one String key: the groups must not
-- depend on enable_fixed_and_packed_string_keys_in_aggregation, two-level, external or adaptive aggregation.
-- Without short-circuit evaluation, `if(c, NULL, x)` keeps the value of x under each NULL, also a non-empty string.
-- The checksums hash a tuple, so they also cover the groups whose key is NULL (`cityHash64(NULL, x)` is NULL).
DROP TABLE IF EXISTS t_npk;
CREATE TABLE t_npk (x UInt64, k UInt32, kn Nullable(UInt32), k8 UInt8, s String, sn Nullable(String), sl LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_npk SELECT number, number % 97, if(number % 7 = 0, NULL, number % 89), number % 11, toString(number % 101), if(number % 5 = 0, NULL, concat('v', toString(number % 103))), if(number % 3 = 0, NULL, toString(number % 13)) FROM numbers(10000) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'sn,k', 'default', count(), sum(cityHash64((sn, k, c, sx))) FROM (SELECT sn, k, count() AS c, sum(x) AS sx FROM t_npk GROUP BY sn, k);
SELECT 'sn,k', 'off', count(), sum(cityHash64((sn, k, c, sx))) FROM (SELECT sn, k, count() AS c, sum(x) AS sx FROM t_npk GROUP BY sn, k) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'sn,k', 'two-level', count(), sum(cityHash64((sn, k, c, sx))) FROM (SELECT sn, k, count() AS c, sum(x) AS sx FROM t_npk GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'sn,k', 'external', count(), sum(cityHash64((sn, k, c, sx))) FROM (SELECT sn, k, count() AS c, sum(x) AS sx FROM t_npk GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_block_size = 5000;
SELECT 'sn,k', 'adaptive staged', count(), sum(cityHash64((sn, k, c, sx))) FROM (SELECT sn, k, count() AS c, sum(x) AS sx FROM t_npk GROUP BY sn, k) SETTINGS adaptive_aggregator_freeze_threshold = 0, max_block_size = 1000;
SELECT 'k,sn', 'default', count(), sum(cityHash64((k, sn, c, sx))) FROM (SELECT k, sn, count() AS c, sum(x) AS sx FROM t_npk GROUP BY k, sn);
SELECT 'k,sn', 'off', count(), sum(cityHash64((k, sn, c, sx))) FROM (SELECT k, sn, count() AS c, sum(x) AS sx FROM t_npk GROUP BY k, sn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'k,sn', 'two-level', count(), sum(cityHash64((k, sn, c, sx))) FROM (SELECT k, sn, count() AS c, sum(x) AS sx FROM t_npk GROUP BY k, sn) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 's,kn', 'default', count(), sum(cityHash64((s, kn, c))) FROM (SELECT s, kn, count() AS c FROM t_npk GROUP BY s, kn);
SELECT 's,kn', 'off', count(), sum(cityHash64((s, kn, c))) FROM (SELECT s, kn, count() AS c FROM t_npk GROUP BY s, kn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 's,kn', 'two-level', count(), sum(cityHash64((s, kn, c))) FROM (SELECT s, kn, count() AS c FROM t_npk GROUP BY s, kn) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'sl,k8', 'default', count(), sum(cityHash64((sl, k8, c))) FROM (SELECT sl, k8, count() AS c FROM t_npk GROUP BY sl, k8);
SELECT 'sl,k8', 'off', count(), sum(cityHash64((sl, k8, c))) FROM (SELECT sl, k8, count() AS c FROM t_npk GROUP BY sl, k8) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'sl,k8', 'two-level', count(), sum(cityHash64((sl, k8, c))) FROM (SELECT sl, k8, count() AS c FROM t_npk GROUP BY sl, k8) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'sl,k8', 'external', count(), sum(cityHash64((sl, k8, c))) FROM (SELECT sl, k8, count() AS c FROM t_npk GROUP BY sl, k8) SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_block_size = 5000;
SELECT 'k8,sl', 'default', count(), sum(cityHash64((k8, sl, c))) FROM (SELECT k8, sl, count() AS c FROM t_npk GROUP BY k8, sl);
SELECT 'k8,sl', 'off', count(), sum(cityHash64((k8, sl, c))) FROM (SELECT k8, sl, count() AS c FROM t_npk GROUP BY k8, sl) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'k8,sl', 'two-level', count(), sum(cityHash64((k8, sl, c))) FROM (SELECT k8, sl, count() AS c FROM t_npk GROUP BY k8, sl) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'kn,k8,sn', 'default', count(), sum(cityHash64((kn, k8, sn, mx))) FROM (SELECT kn, k8, sn, max(x) AS mx FROM t_npk GROUP BY kn, k8, sn);
SELECT 'kn,k8,sn', 'off', count(), sum(cityHash64((kn, k8, sn, mx))) FROM (SELECT kn, k8, sn, max(x) AS mx FROM t_npk GROUP BY kn, k8, sn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'kn,k8,sn', 'two-level', count(), sum(cityHash64((kn, k8, sn, mx))) FROM (SELECT kn, k8, sn, max(x) AS mx FROM t_npk GROUP BY kn, k8, sn) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'kn,k8,sn', 'external', count(), sum(cityHash64((kn, k8, sn, mx))) FROM (SELECT kn, k8, sn, max(x) AS mx FROM t_npk GROUP BY kn, k8, sn) SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_block_size = 5000;
SELECT 'kn,k8,sn', 'adaptive staged', count(), sum(cityHash64((kn, k8, sn, mx))) FROM (SELECT kn, k8, sn, max(x) AS mx FROM t_npk GROUP BY kn, k8, sn) SETTINGS adaptive_aggregator_freeze_threshold = 0, max_block_size = 1000;
SELECT 'sn,k void', 'default', count(), sum(cityHash64((sn, k))) FROM (SELECT sn, k FROM t_npk GROUP BY sn, k);
SELECT 'sn,k void', 'off', count(), sum(cityHash64((sn, k))) FROM (SELECT sn, k FROM t_npk GROUP BY sn, k) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'sn,k void', 'two-level', count(), sum(cityHash64((sn, k))) FROM (SELECT sn, k FROM t_npk GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'sn,k void', 'adaptive staged', count(), sum(cityHash64((sn, k))) FROM (SELECT sn, k FROM t_npk GROUP BY sn, k) SETTINGS adaptive_aggregator_freeze_threshold = 0, max_block_size = 1000;
SELECT 'sl,kn void', 'default', count(), sum(cityHash64((sl, kn))) FROM (SELECT sl, kn FROM t_npk GROUP BY sl, kn);
SELECT 'sl,kn void', 'off', count(), sum(cityHash64((sl, kn))) FROM (SELECT sl, kn FROM t_npk GROUP BY sl, kn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'sl,kn void', 'two-level', count(), sum(cityHash64((sl, kn))) FROM (SELECT sl, kn FROM t_npk GROUP BY sl, kn) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'sl,kn void', 'external', count(), sum(cityHash64((sl, kn))) FROM (SELECT sl, kn FROM t_npk GROUP BY sl, kn) SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_block_size = 5000;
SELECT 'limit by', 'default', count(), sum(cityHash64((sn, k, x))) FROM (SELECT sn, k, x FROM t_npk ORDER BY x LIMIT 2 BY sn, k);
SELECT 'limit by', 'off', count(), sum(cityHash64((sn, k, x))) FROM (SELECT sn, k, x FROM t_npk ORDER BY x LIMIT 2 BY sn, k) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'limit by lc', 'default', count(), sum(cityHash64((sl, kn, x))) FROM (SELECT sl, kn, x FROM t_npk ORDER BY x LIMIT 1 BY sl, kn);
SELECT 'limit by lc', 'off', count(), sum(cityHash64((sl, kn, x))) FROM (SELECT sl, kn, x FROM t_npk ORDER BY x LIMIT 1 BY sl, kn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'limit -n by', 'default', count(), sum(cityHash64((sn, k, x))) FROM (SELECT sn, k, x FROM t_npk ORDER BY x LIMIT -2 BY sn, k);
SELECT 'limit -n by', 'off', count(), sum(cityHash64((sn, k, x))) FROM (SELECT sn, k, x FROM t_npk ORDER BY x LIMIT -2 BY sn, k) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'limit -n by lc', 'default', count(), sum(cityHash64((sl, kn, x))) FROM (SELECT sl, kn, x FROM t_npk ORDER BY x LIMIT -1 BY sl, kn);
SELECT 'limit -n by lc', 'off', count(), sum(cityHash64((sl, kn, x))) FROM (SELECT sl, kn, x FROM t_npk ORDER BY x LIMIT -1 BY sl, kn) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
-- Any non-zero byte of a null map is a NULL. With a UInt8 condition, `if(c, NULL, x)` takes c as the null map: every NULL below
-- has the byte 2 over a non-empty string, and the same rows with the byte 1 must give the same groups.
SELECT 'null byte 2', 'sn,k', 'default', count(), countIf(sn IS NULL), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM (SELECT if(toUInt8(bitAnd(number, 2)), NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY sn, k) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'null byte 1', 'sn,k', 'default', count(), countIf(sn IS NULL), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM (SELECT if(bitAnd(number, 2) != 0, NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY sn, k) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'null byte 2', 'sn,k', 'two-level', count(), countIf(sn IS NULL), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM (SELECT if(toUInt8(bitAnd(number, 2)), NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY sn, k) SETTINGS short_circuit_function_evaluation = 'disable', group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'null byte 1', 'sn,k', 'two-level', count(), countIf(sn IS NULL), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM (SELECT if(bitAnd(number, 2) != 0, NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY sn, k) SETTINGS short_circuit_function_evaluation = 'disable', group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SELECT 'null byte 2', 'k,sn', 'default', count(), countIf(sn IS NULL), sum(cityHash64((k, sn, c))) FROM (SELECT k, sn, count() AS c FROM (SELECT if(toUInt8(bitAnd(number, 2)), NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY k, sn) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'null byte 1', 'k,sn', 'default', count(), countIf(sn IS NULL), sum(cityHash64((k, sn, c))) FROM (SELECT k, sn, count() AS c FROM (SELECT if(bitAnd(number, 2) != 0, NULL, toString(number % 100)) AS sn, toUInt32(number % 7) AS k FROM numbers(10000)) GROUP BY k, sn) SETTINGS short_circuit_function_evaluation = 'disable';
DROP TABLE t_npk;
