-- Sorting and merging by a single key of a 512-bit type.
-- `SortQueueVariants` has no queues that are specialized for `Int512`, `UInt512` and `Decimal512` (see the comment there),
-- so sorted blocks, streams and data parts with such a key are merged with the generic cursor.
-- Every result is checked against a small integer column that the keys are calculated from.

DROP VIEW IF EXISTS v_sort_512;
DROP VIEW IF EXISTS v_sort_512_streams;
DROP TABLE IF EXISTS t_sort_512_int;
DROP TABLE IF EXISTS t_sort_512_nullable_decimal;

-- `h` is a permutation of 0 .. 999, and every key grows with `h`. The keys differ above the low 256 bits,
-- and the low bits of `u` go down while the value goes up. A tenth of the rows of the `Nullable` keys are NULL:
-- `h_nulls_greatest` and `h_nulls_least` are `h` with such rows replaced by a value above or below all the others.
CREATE VIEW v_sort_512 AS
SELECT
    toInt32(number * 7919 % 1000) AS h,
    (toInt512(h) - 500) * bitShiftLeft(toInt512(1), 300) AS i,
    toUInt512(h) * bitShiftLeft(toUInt512(1), 400) + toUInt32(1000 - h) AS u,
    (toDecimal512(h, 100) - 500) / 7 AS d,
    if(h % 10 = 0, NULL, i) AS ni,
    if(h % 10 = 0, NULL, u) AS nu,
    if(h % 10 = 0, NULL, d) AS nd,
    if(h % 10 = 0, 1000, h) AS h_nulls_greatest,
    if(h % 10 = 0, -1, h) AS h_nulls_least
FROM numbers(1000);

CREATE VIEW v_sort_512_streams AS
SELECT * FROM v_sort_512 WHERE h % 2 = 0
UNION ALL
SELECT * FROM v_sort_512 WHERE h % 2 = 1;

SELECT toTypeName(i), toTypeName(u), toTypeName(d), toTypeName(ni), toTypeName(nu), toTypeName(nd), count(), uniqExact(h), min(h), max(h) FROM v_sort_512;

SELECT '-- many sorted blocks of one stream';
SELECT * FROM
(
    SELECT 'Int512' AS key, groupArray(h) = range(1000) AS sorted FROM (SELECT h FROM v_sort_512 ORDER BY i)
    UNION ALL SELECT 'Int512 DESC', groupArray(h) = arrayReverse(range(1000)) FROM (SELECT h FROM v_sort_512 ORDER BY i DESC)
    UNION ALL SELECT 'UInt512', groupArray(h) = range(1000) FROM (SELECT h FROM v_sort_512 ORDER BY u)
    UNION ALL SELECT 'UInt512 DESC', groupArray(h) = arrayReverse(range(1000)) FROM (SELECT h FROM v_sort_512 ORDER BY u DESC)
    UNION ALL SELECT 'Decimal512', groupArray(h) = range(1000) FROM (SELECT h FROM v_sort_512 ORDER BY d)
    UNION ALL SELECT 'Decimal512 DESC', groupArray(h) = arrayReverse(range(1000)) FROM (SELECT h FROM v_sort_512 ORDER BY d DESC)
    UNION ALL SELECT 'Nullable(Int512)', (groupArray(h_nulls_greatest) AS a) = arraySort(a) AND length(a) = 1000 FROM (SELECT h_nulls_greatest FROM v_sort_512 ORDER BY ni)
    UNION ALL SELECT 'Nullable(Int512) DESC NULLS FIRST', (groupArray(h_nulls_greatest) AS a) = arrayReverseSort(a) AND length(a) = 1000 FROM (SELECT h_nulls_greatest FROM v_sort_512 ORDER BY ni DESC NULLS FIRST)
    UNION ALL SELECT 'Nullable(UInt512) NULLS FIRST', (groupArray(h_nulls_least) AS a) = arraySort(a) AND length(a) = 1000 FROM (SELECT h_nulls_least FROM v_sort_512 ORDER BY nu NULLS FIRST)
    UNION ALL SELECT 'Nullable(UInt512) DESC', (groupArray(h_nulls_least) AS a) = arrayReverseSort(a) AND length(a) = 1000 FROM (SELECT h_nulls_least FROM v_sort_512 ORDER BY nu DESC)
    UNION ALL SELECT 'Nullable(Decimal512)', (groupArray(h_nulls_greatest) AS a) = arraySort(a) AND length(a) = 1000 FROM (SELECT h_nulls_greatest FROM v_sort_512 ORDER BY nd)
    UNION ALL SELECT 'Nullable(Decimal512) DESC', (groupArray(h_nulls_least) AS a) = arrayReverseSort(a) AND length(a) = 1000 FROM (SELECT h_nulls_least FROM v_sort_512 ORDER BY nd DESC)
)
ORDER BY key
SETTINGS max_threads = 1, max_block_size = 37;

SELECT '-- many sorted blocks of one stream, with a limit';
SELECT * FROM
(
    SELECT 'Int512' AS key, groupArray(h) = range(7) AS sorted FROM (SELECT h FROM v_sort_512 ORDER BY i LIMIT 7)
    UNION ALL SELECT 'UInt512 DESC', groupArray(h) = arrayReverse(range(900, 1000)) FROM (SELECT h FROM v_sort_512 ORDER BY u DESC LIMIT 100)
    UNION ALL SELECT 'Decimal512', groupArray(h) = range(300, 450) FROM (SELECT h FROM v_sort_512 ORDER BY d LIMIT 300, 150)
    UNION ALL SELECT 'Nullable(Decimal512) NULLS FIRST', groupArray(h_nulls_least) = arrayConcat(arrayWithConstant(100, -1), [1, 2, 3]) FROM (SELECT h_nulls_least FROM v_sort_512 ORDER BY nd NULLS FIRST LIMIT 103)
)
ORDER BY key
SETTINGS max_threads = 1, max_block_size = 37;

SELECT '-- several sorted streams';
SELECT * FROM
(
    SELECT 'Int512' AS key, groupArray(h) = range(1000) AS sorted FROM (SELECT h FROM v_sort_512_streams ORDER BY i)
    UNION ALL SELECT 'UInt512 DESC', groupArray(h) = arrayReverse(range(1000)) FROM (SELECT h FROM v_sort_512_streams ORDER BY u DESC)
    UNION ALL SELECT 'Decimal512, with a limit', groupArray(h) = range(10) FROM (SELECT h FROM v_sort_512_streams ORDER BY d LIMIT 10)
    UNION ALL SELECT 'Nullable(Decimal512)', (groupArray(h_nulls_greatest) AS a) = arraySort(a) AND length(a) = 1000 FROM (SELECT h_nulls_greatest FROM v_sort_512_streams ORDER BY nd)
)
ORDER BY key
SETTINGS max_threads = 2, max_block_size = 37;

SELECT '-- data parts';
CREATE TABLE t_sort_512_int (k Int512, h Int32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_sort_512_nullable_decimal (k Nullable(Decimal(153, 100)), h Int32) ENGINE = MergeTree ORDER BY k SETTINGS allow_nullable_key = 1;
SYSTEM STOP MERGES t_sort_512_int;
SYSTEM STOP MERGES t_sort_512_nullable_decimal;
INSERT INTO t_sort_512_int SELECT i, h FROM v_sort_512 WHERE h % 2 = 0;
INSERT INTO t_sort_512_int SELECT i, h FROM v_sort_512 WHERE h % 2 = 1;
INSERT INTO t_sort_512_nullable_decimal SELECT nd, h_nulls_greatest FROM v_sort_512 WHERE h % 2 = 0;
INSERT INTO t_sort_512_nullable_decimal SELECT nd, h_nulls_greatest FROM v_sort_512 WHERE h % 2 = 1;

-- The parts are merged while they are read in the order of the key.
SELECT uniqExact(_part) > 1, groupArray(h) = range(1000) FROM (SELECT _part, h FROM t_sort_512_int ORDER BY k) SETTINGS optimize_read_in_order = 1, max_threads = 1;
SELECT uniqExact(_part) > 1, (groupArray(h) AS a) = arraySort(a) AND length(a) = 1000 FROM (SELECT _part, h FROM t_sort_512_nullable_decimal ORDER BY k) SETTINGS optimize_read_in_order = 1, max_threads = 1;

-- The rows of a merged part are in the order of the key, ascending or descending: the test runner randomizes the direction.
SYSTEM START MERGES t_sort_512_int;
SYSTEM START MERGES t_sort_512_nullable_decimal;
OPTIMIZE TABLE t_sort_512_int FINAL;
OPTIMIZE TABLE t_sort_512_nullable_decimal FINAL;
SELECT uniqExact(_part), (groupArray(h) AS a) = range(1000) OR a = arrayReverse(range(1000)) FROM (SELECT _part, h FROM t_sort_512_int ORDER BY _part, _part_offset);
SELECT uniqExact(_part), ((groupArray(h) AS a) = arraySort(a) OR a = arrayReverseSort(a)) AND length(a) = 1000 FROM (SELECT _part, h FROM t_sort_512_nullable_decimal ORDER BY _part, _part_offset);

DROP TABLE t_sort_512_int;
DROP TABLE t_sort_512_nullable_decimal;
DROP VIEW v_sort_512_streams;
DROP VIEW v_sort_512;
