-- Coexistence of `with_buckets` + `map_normalize_keys = 1`, wide-row binary-search lookup
-- boundaries (`0, 1, 15, 16, 17, 64, 128` keys, `''`, NUL, UTF-8, schema drift),
-- heterogeneous `Merge` / `Distributed` mixes, and `serialization_info_version = 'basic'` guardrails.

SET enable_analyzer = 1;

SELECT '=== 1. Coexistence: with_buckets + map_normalize_keys=1 (String Map + UInt64 Map) ===';

DROP TABLE IF EXISTS t_het_coexist;
CREATE TABLE t_het_coexist
(
    id UInt64,
    ms Map(String, Int64),
    mu Map(UInt64, String)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_het_coexist
SELECT
    number,
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(99 - i), 3, '0')), range(100)), arrayMap(i -> toInt64(number * 1000 + (99 - i)), range(100))),
    mapFromArrays(arrayMap(i -> toUInt64(99 - i), range(100)), arrayMap(i -> concat('u_', toString(number * 1000 + (99 - i))), range(100)))
FROM numbers(5);

SELECT countIf(explain LIKE '%ms.key_k_050%') > 0, countIf(explain LIKE '%ms.exists_k_099%') > 0, countIf(explain LIKE '%mu.key_50%') > 0
FROM (
    EXPLAIN actions = 1
    SELECT ms['k_050'], mapContains(ms, 'k_099'), mu[50] FROM t_het_coexist
    SETTINGS optimize_functions_to_subcolumns = 1
);

SELECT id, ms['k_000'], ms['k_050'], ms['k_099'], ms['absent'], mapContains(ms, 'k_050'), mapContains(ms, 'absent'), mu[0], mu[50], mu[99], mu[999]
FROM t_het_coexist ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, ms['k_000'], ms['k_050'], ms['k_099'], ms['absent'], mapContains(ms, 'k_050'), mapContains(ms, 'absent'), mu[0], mu[50], mu[99], mu[999]
FROM t_het_coexist ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT countIf(mapKeys(ms) != arraySort(arrayDistinct(mapKeys(ms)))) FROM t_het_coexist;

DROP TABLE t_het_coexist;

SELECT '=== 2. Wide-row sorted binary search boundaries & schema drift (basic + with_buckets) ===';

DROP TABLE IF EXISTS t_het_bsearch_basic;
DROP TABLE IF EXISTS t_het_bsearch_buckets;

CREATE TABLE t_het_bsearch_basic (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

CREATE TABLE t_het_bsearch_buckets (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_het_bsearch_basic
SELECT
    number AS id,
    multiIf(
        number % 8 = 0, CAST(map(), 'Map(String, Int64)'),
        number % 8 = 1, map('', toInt64(number)),
        number % 8 = 2, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(14 - i), 3, '0')), range(15)), arrayMap(i -> toInt64(number * 1000 + (14 - i)), range(15))),
        number % 8 = 3, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(15 - i), 3, '0')), range(16)), arrayMap(i -> toInt64(number * 1000 + (15 - i)), range(16))),
        number % 8 = 4, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(16 - i), 3, '0')), range(17)), arrayMap(i -> toInt64(number * 1000 + (16 - i)), range(17))),
        number % 8 = 5, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(63 - i), 3, '0')), range(64)), arrayMap(i -> toInt64(number * 1000 + (63 - i)), range(64))),
        number % 8 = 6, mapFromArrays(arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(127 - i), 3, '0')), range(128)), ['', 'a\0b', 'π']), arrayConcat(arrayMap(i -> toInt64(number * 1000 + (127 - i)), range(128)), [toInt64(1), toInt64(2), toInt64(3)])),
        mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(i + (number % 5)), 3, '0')), range(40)), arrayMap(i -> toInt64(number * 1000 + i), range(40)))
    )
FROM numbers(32);

INSERT INTO t_het_bsearch_buckets SELECT * FROM t_het_bsearch_basic;

SELECT 'basic_diffs', count() FROM
(
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_014'] v14, m['k_015'] v15, m['k_016'] v16, m['k_063'] v63, m['k_127'] v127, m['zzz'] vz,
           mapContains(m, '') e_e, mapContains(m, 'k_015') e15, mapContains(m, 'k_016') e16, mapContains(m, 'k_127') e127, mapContains(m, 'zzz') ez
    FROM t_het_bsearch_basic SETTINGS optimize_functions_to_subcolumns = 1
) a
FULL OUTER JOIN
(
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_014'] v14, m['k_015'] v15, m['k_016'] v16, m['k_063'] v63, m['k_127'] v127, m['zzz'] vz,
           mapContains(m, '') e_e, mapContains(m, 'k_015') e15, mapContains(m, 'k_016') e16, mapContains(m, 'k_127') e127, mapContains(m, 'zzz') ez
    FROM t_het_bsearch_basic SETTINGS optimize_functions_to_subcolumns = 0
) b USING (id)
WHERE (a.v_e, a.v_n, a.v_u, a.v0, a.v14, a.v15, a.v16, a.v63, a.v127, a.vz, a.e_e, a.e15, a.e16, a.e127, a.ez)
   != (b.v_e, b.v_n, b.v_u, b.v0, b.v14, b.v15, b.v16, b.v63, b.v127, b.vz, b.e_e, b.e15, b.e16, b.e127, b.ez);

SELECT 'buckets_diffs', count() FROM
(
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_014'] v14, m['k_015'] v15, m['k_016'] v16, m['k_063'] v63, m['k_127'] v127, m['zzz'] vz,
           mapContains(m, '') e_e, mapContains(m, 'k_015') e15, mapContains(m, 'k_016') e16, mapContains(m, 'k_127') e127, mapContains(m, 'zzz') ez
    FROM t_het_bsearch_buckets SETTINGS optimize_functions_to_subcolumns = 1
) a
FULL OUTER JOIN
(
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_014'] v14, m['k_015'] v15, m['k_016'] v16, m['k_063'] v63, m['k_127'] v127, m['zzz'] vz,
           mapContains(m, '') e_e, mapContains(m, 'k_015') e15, mapContains(m, 'k_016') e16, mapContains(m, 'k_127') e127, mapContains(m, 'zzz') ez
    FROM t_het_bsearch_buckets SETTINGS optimize_functions_to_subcolumns = 0
) b USING (id)
WHERE (a.v_e, a.v_n, a.v_u, a.v0, a.v14, a.v15, a.v16, a.v63, a.v127, a.vz, a.e_e, a.e15, a.e16, a.e127, a.ez)
   != (b.v_e, b.v_n, b.v_u, b.v0, b.v14, b.v15, b.v16, b.v63, b.v127, b.vz, b.e_e, b.e15, b.e16, b.e127, b.ez);

DROP TABLE t_het_bsearch_basic;
DROP TABLE t_het_bsearch_buckets;

SELECT '=== 3. Heterogeneous Merge / Buffer / Distributed over mixed tables ===';

DROP TABLE IF EXISTS t_mix_m1;
DROP TABLE IF EXISTS t_mix_m2;
DROP TABLE IF EXISTS t_mix_m3;
DROP TABLE IF EXISTS t_mix_merge_all;
DROP TABLE IF EXISTS t_mix_merge_norm;
DROP TABLE IF EXISTS t_mix_dist;

CREATE TABLE t_mix_m1 (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1;

CREATE TABLE t_mix_m2 (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets', map_normalize_keys = 1;

CREATE TABLE t_mix_m3 (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0;

INSERT INTO t_mix_m1 VALUES (1, {'z': 10, 'a': 1});
INSERT INTO t_mix_m2 VALUES (2, {'z': 20, 'a': 2});
INSERT INTO t_mix_m3 VALUES (3, {'z': 30, 'a': 3});

CREATE TABLE t_mix_merge_all (id UInt64, m Map(String, Int64)) ENGINE = Merge(currentDatabase(), '^t_mix_m[123]$');
CREATE TABLE t_mix_merge_norm (id UInt64, m Map(String, Int64)) ENGINE = Merge(currentDatabase(), '^t_mix_m[12]$');
CREATE TABLE t_mix_dist (id UInt64, m Map(String, Int64)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_mix_m1);

-- Homogeneous normalized Merge (basic + with_buckets both map_normalize_keys=1) SHOULD rewrite to m.key_a
SELECT countIf(explain LIKE '%m.key_a%') > 0 FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_mix_merge_norm SETTINGS optimize_functions_to_subcolumns = 1);
-- Heterogeneous Merge (includes map_normalize_keys=0 table t_mix_m3) bails out cleanly and returns exact results
SELECT countIf(explain LIKE '%m.key_a%') FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_mix_merge_all SETTINGS optimize_functions_to_subcolumns = 1);
SELECT id, m['a'], m['z'], mapContains(m, 'a') FROM t_mix_merge_all ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['z'], mapContains(m, 'a') FROM t_mix_dist ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE t_mix_dist;
DROP TABLE t_mix_merge_norm;
DROP TABLE t_mix_merge_all;
DROP TABLE t_mix_m3;
DROP TABLE t_mix_m2;
DROP TABLE t_mix_m1;

SELECT '=== 4. DDL guardrails for map_normalize_keys & serialization_info_version ===';

DROP TABLE IF EXISTS t_het_guard;
CREATE TABLE t_het_guard (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'basic', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_het_guard (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;

ALTER TABLE t_het_guard MODIFY SETTING serialization_info_version = 'basic'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_het_guard MODIFY SETTING map_normalize_keys = 0;
ALTER TABLE t_het_guard MODIFY SETTING serialization_info_version = 'basic';
DROP TABLE t_het_guard;

SELECT 'OK';
