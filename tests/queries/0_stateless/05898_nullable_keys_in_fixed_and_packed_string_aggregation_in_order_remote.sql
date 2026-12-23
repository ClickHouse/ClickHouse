-- Nullable and LowCardinality(Nullable) keys in the methods of fixed-width keys and one String key under ROLLUP, CUBE,
-- GROUPING SETS, remote(), aggregation in order and long strings: the groups must not depend on the method.
-- Without short-circuit evaluation, `if(c, NULL, x)` keeps the value of x under each NULL, also a non-empty string.
-- The checksums hash a tuple, so they also cover the groups whose key is NULL (`cityHash64(NULL, x)` is NULL).
DROP TABLE IF EXISTS t_npk;
CREATE TABLE t_npk (x UInt64, k UInt32, kn Nullable(UInt32), k8 UInt8, s String, sn Nullable(String), sl LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_npk SELECT number, number % 97, if(number % 7 = 0, NULL, number % 89), number % 11, toString(number % 101), if(number % 5 = 0, NULL, concat('v', toString(number % 103))), if(number % 3 = 0, NULL, toString(number % 13)) FROM numbers(10000) SETTINGS short_circuit_function_evaluation = 'disable';
-- ROLLUP, CUBE and GROUPING SETS merge the groups of the key subsets with the method of their keys.
SELECT 'rollup', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY ROLLUP(sn, k));
SELECT 'rollup', 'off', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY ROLLUP(sn, k)) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'rollup use_nulls', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY ROLLUP(sn, k)) SETTINGS group_by_use_nulls = 1;
SELECT 'cube', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY CUBE(sn, k));
SELECT 'cube', 'off', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY CUBE(sn, k)) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'cube use_nulls', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY CUBE(sn, k)) SETTINGS group_by_use_nulls = 1;
SELECT 'grouping sets', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY GROUPING SETS ((sn, k), (k)));
SELECT 'grouping sets', 'off', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY GROUPING SETS ((sn, k), (k))) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'grouping sets use_nulls', 'default', count(), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY GROUPING SETS ((sn, k), (k))) SETTINGS group_by_use_nulls = 1;
-- Two servers: each group counts the rows of both, with two-level blocks from the shards and a serialized plan or not.
SELECT 'remote', 'local', count(), sum(c) * 2, sum(cityHash64((sn, k, c * 2))) FROM (SELECT sn, k, count() AS c FROM t_npk GROUP BY sn, k);
SELECT 'remote', 'two-level', count(), sum(c), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_npk) GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 0, serialize_query_plan = 0;
SELECT 'remote', 'memory efficient', count(), sum(c), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_npk) GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 1, serialize_query_plan = 0;
SELECT 'remote', 'plan', count(), sum(c), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_npk) GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 0, serialize_query_plan = 1;
SELECT 'remote', 'plan memory efficient', count(), sum(c), sum(cityHash64((sn, k, c))) FROM (SELECT sn, k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_npk) GROUP BY sn, k) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 1, serialize_query_plan = 1;
DROP TABLE t_npk;
-- A Nullable(FixedString) key, with a non-zero value under each NULL.
DROP TABLE IF EXISTS t_npk_fs;
CREATE TABLE t_npk_fs (x UInt64, f Nullable(FixedString(4)), s String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_npk_fs SELECT number, if(number % 6 = 0, NULL, toFixedString(leftPad(toString(number % 37), 4, 'z'), 4)), toString(number % 23) FROM numbers(10000) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'f,s', 'default', count(), sum(cityHash64((f, s, c, sx))) FROM (SELECT f, s, count() AS c, sum(x) AS sx FROM t_npk_fs GROUP BY f, s);
SELECT 'f,s', 'off', count(), sum(cityHash64((f, s, c, sx))) FROM (SELECT f, s, count() AS c, sum(x) AS sx FROM t_npk_fs GROUP BY f, s) SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0;
SELECT 'f,s', 'two-level', count(), sum(cityHash64((f, s, c, sx))) FROM (SELECT f, s, count() AS c, sum(x) AS sx FROM t_npk_fs GROUP BY f, s) SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
DROP TABLE t_npk_fs;
-- Aggregation in order builds a state for each run of equal `k`: runs of 2 and of 150 rows pack their rows one by one, runs of
-- 600 rows in a batch, and a run split by a block does both. A NULL holds a non-empty string or a non-zero number, and `kl`
-- and `kf` are LowCardinality fixed-width keys.
DROP TABLE IF EXISTS t_npk_io;
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_npk_io (k UInt32, kl LowCardinality(Nullable(UInt32)), sn Nullable(String), x UInt64, kn Nullable(UInt32), sl LowCardinality(Nullable(String)), kf LowCardinality(FixedString(2))) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_npk_io SELECT multiIf(number < 4000, intDiv(number, 2), number < 10000, 2000 + intDiv(number - 4000, 150), 2040 + intDiv(number - 10000, 600)), if(number % 4 = 0, NULL, number % 9), if(number % 3 = 0, NULL, concat('w', toString(number % 17))), number, if(number % 5 = 0, NULL, number % 7), if(number % 3 = 1, NULL, toString(number % 11)), toFixedString(toString(number % 9), 2) FROM numbers(13000) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT 'in order', 'k,sn', 'in order', count(), sum(cityHash64((k, sn, c, sx))) FROM (SELECT k, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, sn) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,sn', 'hash', count(), sum(cityHash64((k, sn, c, sx))) FROM (SELECT k, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, sn) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
SELECT 'in order', 'k,kl,sn', 'in order', count(), sum(cityHash64((k, kl, sn, c, sx))) FROM (SELECT k, kl, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kl, sn) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,kl,sn', 'hash', count(), sum(cityHash64((k, kl, sn, c, sx))) FROM (SELECT k, kl, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kl, sn) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
SELECT 'in order', 'k,kn,sn', 'in order', count(), sum(cityHash64((k, kn, sn, c, sx))) FROM (SELECT k, kn, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kn, sn) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,kn,sn', 'hash', count(), sum(cityHash64((k, kn, sn, c, sx))) FROM (SELECT k, kn, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kn, sn) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
SELECT 'in order', 'k,kn,sl', 'in order', count(), sum(cityHash64((k, kn, sl, c, sx))) FROM (SELECT k, kn, sl, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kn, sl) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,kn,sl', 'hash', count(), sum(cityHash64((k, kn, sl, c, sx))) FROM (SELECT k, kn, sl, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kn, sl) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
SELECT 'in order', 'k,kf,sn', 'in order', count(), sum(cityHash64((k, kf, sn, c, sx))) FROM (SELECT k, kf, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kf, sn) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,kf,sn', 'hash', count(), sum(cityHash64((k, kf, sn, c, sx))) FROM (SELECT k, kf, sn, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kf, sn) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
SELECT 'in order', 'k,kl,kf,sl', 'in order', count(), sum(cityHash64((k, kl, kf, sl, c, sx))) FROM (SELECT k, kl, kf, sl, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kl, kf, sl) SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_block_size = 1000;
SELECT 'in order', 'k,kl,kf,sl', 'hash', count(), sum(cityHash64((k, kl, kf, sl, c, sx))) FROM (SELECT k, kl, kf, sl, count() AS c, sum(x) AS sx FROM t_npk_io GROUP BY k, kl, kf, sl) SETTINGS optimize_aggregation_in_order = 0, max_block_size = 1000;
DROP TABLE t_npk_io;
-- 82 MB of strings, 8 MB of them not under NULL, in one block: both methods must fit the same memory limit.
SELECT 'long strings under NULL', 'default', count(), sum(c) FROM (SELECT toUInt32(number % 7) AS k, if(number % 10 != 0, NULL, repeat('abcdefgh', 512)) AS s, count() AS c FROM numbers(20000) GROUP BY k, s) SETTINGS short_circuit_function_evaluation = 'disable', max_block_size = 20000, max_threads = 1, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = 140000000;
SELECT 'long strings under NULL', 'off', count(), sum(c) FROM (SELECT toUInt32(number % 7) AS k, if(number % 10 != 0, NULL, repeat('abcdefgh', 512)) AS s, count() AS c FROM numbers(20000) GROUP BY k, s) SETTINGS short_circuit_function_evaluation = 'disable', max_block_size = 20000, max_threads = 1, enable_adaptive_aggregator = 0, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = 140000000, enable_fixed_and_packed_string_keys_in_aggregation = 0;
