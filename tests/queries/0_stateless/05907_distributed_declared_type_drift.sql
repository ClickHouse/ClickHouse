-- Tags: shard

-- A `Distributed` table may declare a column with a type that the shard table's type converts to without
-- reordering (05227). A shard resolves its own table, so the query sent to it casts such a column to the
-- declared type, and expressions, filters and aggregate states come out as over a table of the declared types.
-- The `formatRow` lines set `serialize_query_plan = 0`: a serialized plan names the arguments by its actions, also on master.

DROP TABLE IF EXISTS b16_2;
DROP TABLE IF EXISTS b16;
DROP TABLE IF EXISTS m32;
DROP TABLE IF EXISTS m16;
DROP TABLE IF EXISTS da;
DROP TABLE IF EXISTS d2;
DROP TABLE IF EXISTS d1;
DROP TABLE IF EXISTS d_s;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS d_arr2;
DROP TABLE IF EXISTS d_arr;
DROP TABLE IF EXISTS t_arr;
DROP TABLE IF EXISTS d_a;
DROP TABLE IF EXISTS t_a;
DROP TABLE IF EXISTS d_fs;
DROP TABLE IF EXISTS t_fs;
DROP TABLE IF EXISTS t_r;
DROP TABLE IF EXISTS t_u;
DROP TABLE IF EXISTS t_i;
DROP TABLE IF EXISTS t8;

CREATE TABLE t8 (k UInt32, n UInt8, dec Decimal(9, 2), INDEX bf n TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k;
INSERT INTO t8 VALUES (1, 1, 1.00), (2, 2, 2.00);
CREATE TABLE d1 (k UInt32, n UInt16, dec Decimal(18, 4)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t8);
CREATE TABLE d2 AS d1 ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t8);

SELECT 'projection';
SELECT k, n, bitNot(n), dec / 3 FROM d1 ORDER BY k;
SELECT k, n, bitNot(n), dec / 3 FROM d2 ORDER BY k;
SELECT k, bitNot(n), dec / 3 FROM d2 ORDER BY k SETTINGS serialize_query_plan = 1;
SELECT k, n FROM d2 ORDER BY k LIMIT AFTER k >= 2;

SELECT 'filter';
SELECT k FROM d1 WHERE bitNot(n) > 65533 AND dec / 3 > 0.333 ORDER BY k;
SELECT k FROM d2 WHERE bitNot(n) > 65533 AND dec / 3 > 0.333 ORDER BY k;
SELECT k FROM d1 PREWHERE bitNot(n) > 65533 ORDER BY k;
-- A `Decimal` bound is compared in the declared type, so it does not overflow the shard's `Decimal(9, 2)`.
SELECT k FROM d1 WHERE dec < 3000000000 ORDER BY k;

SELECT 'a filter pushed into the shard query';
SELECT k FROM (SELECT k, n FROM d1) WHERE bitNot(n) > 65533 ORDER BY k SETTINGS prefer_localhost_replica = 0;
SELECT k FROM (SELECT k, n FROM d2) WHERE bitNot(n) > 65533 ORDER BY k SETTINGS prefer_localhost_replica = 0;

SELECT 'additional_table_filters';
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'bitNot(n) > 65533'};
SELECT count() FROM d2 SETTINGS additional_table_filters = {'d2': 'dec / 3 > 0.333 AND dec / 3 < 0.5'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(x -> bitNot(n) > x, [65533])'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(n -> bitNot(n) = 254, [toUInt8(k)])'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': '(n AS x) > 0 AND bitNot(x) > 65533'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'formatRowNoNewline(\'TSKV\', n, bitNot(n)) = \'n=1\\tbitNot(n)=65534\''}, serialize_query_plan = 0;
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'bitNot(tupleElement(tuple(n), \'n\')) = 65533'}, enable_named_columns_in_function_tuple = 1;
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'n'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': '(toUInt8(2) AS n) = 2 AND bitNot(n) = 253 AND k = 2'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': '(toString(k) AS n) = \'2\' AND length(n) = 1'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': '(bitNot(n) AS n) = 65533 AND n > 65000'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(x -> (x AS n) = 2, [toUInt8(2)]) AND bitNot(n) > 65533'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(x -> (x AS n) = 2 AND bitNot(n) = 253, [toUInt8(2)]) AND bitNot(n) = 65533'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(x -> (x AS n) = 2, [toUInt8(2)]) AND formatRowNoNewline(\'TSKV\', n, bitNot(n)) = \'n=1\\tbitNot(n)=65534\''}, serialize_query_plan = 0;
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(n -> n.x = 1, [CAST(tuple(1), \'Tuple(x UInt8)\')]) AND formatRowNoNewline(\'TSKV\', n, bitNot(n)) = \'n=1\\tbitNot(n)=65534\''}, serialize_query_plan = 0;
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': 'arrayExists(n -> arrayExists(x -> (bitNot(n) AS n) = 254, [1]), [toUInt8(k)])'};
SELECT k FROM d1 ORDER BY k SETTINGS additional_table_filters = {'d1': '(toUInt8(k) AS n) = 1 AND arrayExists(x -> (bitNot(n) AS n) = 254, [1])'};

SELECT 'argument names';
SELECT k, formatRowNoNewline('TSKV', n, bitNot(n)), tupleElement(tuple(n), 'n') FROM d1 ORDER BY k SETTINGS enable_named_columns_in_function_tuple = 1, serialize_query_plan = 0;
SELECT formatRowNoNewline('TSKV', n) AS f, count() FROM d2 GROUP BY f ORDER BY f SETTINGS serialize_query_plan = 0;
SELECT k, bitNot(n) AS n FROM d1 ORDER BY k;
SELECT k, arrayMap(n -> n + d1.n, [1]) FROM d1 ORDER BY k;
SELECT k, arrayMap(x -> formatRowNoNewline('TSKV', n, x), [7]) FROM d1 ORDER BY k SETTINGS serialize_query_plan = 0;

SELECT 'aggregates';
-- The aggregate states of the shards are those of the declared types.
SELECT max(n), sum(bitNot(n)), sum(dec / 3) FROM d2;
SELECT max(n), sum(bitNot(n)) FROM d2 SETTINGS serialize_query_plan = 1;
SELECT n, bitNot(n), count() FROM d1 GROUP BY ROLLUP(n) ORDER BY n SETTINGS group_by_use_nulls = 1;
SELECT n, bitNot(n), count() FROM d1 GROUP BY ROLLUP(n) ORDER BY n SETTINGS group_by_use_nulls = 1, join_use_nulls = 1;

SELECT 'WITH FILL, INTERPOLATE and JOIN';
SELECT k, n FROM d1 ORDER BY k WITH FILL FROM 1 TO 4 INTERPOLATE (n AS bitNot(n));
SELECT k, n FROM d2 ORDER BY k WITH FILL FROM 1 TO 4 INTERPOLATE (n AS bitNot(n));
SELECT k, max(n) AS m FROM d2 GROUP BY k ORDER BY k WITH FILL FROM 1 TO 4 INTERPOLATE (m AS bitNot(m));
CREATE TABLE t_r (k UInt32, x UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_r VALUES (1, 10), (2, 20), (3, 30);
SELECT d1.k, bitNot(d1.n) FROM d1 JOIN t_r ON d1.k = t_r.k ORDER BY d1.k;
SELECT t_r.k, d1.n, bitNot(d1.n) FROM d1 RIGHT JOIN t_r ON d1.k = t_r.k ORDER BY t_r.k SETTINGS join_use_nulls = 1;
SELECT d1.n, count() FROM d1 FULL JOIN t_r ON d1.k = t_r.k GROUP BY ROLLUP(d1.n) ORDER BY d1.n, count() SETTINGS join_use_nulls = 1, group_by_use_nulls = 1;

SELECT 'JOIN USING';
-- The key has the supertype of both sides, which a shard infers from its own table.
CREATE TABLE t_i (n Int8) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_i VALUES (1), (2), (3);
CREATE TABLE t_u (n UInt8) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_u VALUES (1), (3);
SELECT n, bitShiftLeft(n, 15), toTypeName(n) FROM d1 INNER JOIN t_i USING (n) ORDER BY n;
SELECT n FROM d1 INNER JOIN t_i USING (n) WHERE bitShiftLeft(n, 15) > 32768 ORDER BY n;
SELECT n, bitNot(n) FROM d1 RIGHT JOIN t_u USING (n) ORDER BY n;
SELECT n, bitShiftLeft(n, 15) FROM d1 FULL JOIN t_i USING (n) ORDER BY n SETTINGS join_use_nulls = 1;
SELECT max(n), bitShiftLeft(max(n), 15) FROM d2 INNER JOIN t_i USING (n);
SELECT n, bitShiftLeft(n, 15), count() FROM d1 INNER JOIN t_i USING (n) GROUP BY ROLLUP(n) ORDER BY n SETTINGS group_by_use_nulls = 1;

SELECT 'LowCardinality over FixedString';
CREATE TABLE t_fs (k UInt32, s FixedString(4)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_fs VALUES (1, 'a'), (2, 'b');
CREATE TABLE d_fs (k UInt32, s LowCardinality(String)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_fs);
SELECT k, s, length(s) FROM d_fs ORDER BY k;
SELECT s, count() FROM d_fs GROUP BY ROLLUP(s) ORDER BY s SETTINGS group_by_use_nulls = 1;
SELECT t_r.k, d_fs.s, length(d_fs.s) FROM d_fs RIGHT JOIN t_r ON d_fs.k = t_r.k ORDER BY t_r.k SETTINGS join_use_nulls = 1;

SELECT 'ALIAS column of the shard table';
CREATE TABLE t_a (k UInt32, n UInt8, a UInt8 ALIAS n) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_a VALUES (1, 1), (2, 2);
CREATE TABLE d_a (k UInt32, a UInt16) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_a);
SELECT k, a, bitNot(a) FROM d_a ORDER BY k;
SELECT k FROM d_a WHERE bitNot(a) > 65533 ORDER BY k;

SELECT 'ARRAY JOIN and a subcolumn of the declared type';
CREATE TABLE t_arr (k UInt32, a Array(UInt8), n UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_arr VALUES (1, [1], 1), (2, [2, 3], 2);
CREATE TABLE d_arr (k UInt32, a Array(UInt16), n Nullable(UInt16)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_arr);
CREATE TABLE d_arr2 AS d_arr ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_arr);
SELECT k, bitNot(x) FROM d_arr ARRAY JOIN a AS x ORDER BY k, x;
SELECT k, bitNot(x) FROM d_arr LEFT ARRAY JOIN a AS x WHERE bitNot(x) > 65532 ORDER BY k, x SETTINGS prefer_localhost_replica = 0;
SELECT max(x) FROM d_arr2 ARRAY JOIN a AS x;
SELECT k, n.null FROM d_arr WHERE n.null = 1 OR k = 2 ORDER BY k;
SELECT n.null, count() FROM d_arr GROUP BY ROLLUP(n.null) ORDER BY n.null SETTINGS group_by_use_nulls = 1;
SELECT k FROM d_arr ORDER BY k SETTINGS additional_table_filters = {'d_arr': 'n.null = 1 OR k = 2'};
SELECT k FROM d_arr ORDER BY k SETTINGS additional_table_filters = {'d_arr': 'formatRowNoNewline(\'TSKV\', n, n.null) = \'n=1\\tn.null=0\''}, serialize_query_plan = 0;
SELECT t_r.k, d_arr.n.null FROM d_arr RIGHT JOIN t_r ON d_arr.k = t_r.k ORDER BY t_r.k SETTINGS join_use_nulls = 1;
SELECT k, formatRowNoNewline('TSKV', n.null), t.n FROM d_arr ARRAY JOIN [tuple(n)] AS t ORDER BY k SETTINGS enable_named_columns_in_function_tuple = 1, serialize_query_plan = 0;
-- A column named like the subcolumn is read as stored; a dotted column is cast like any other.
CREATE TABLE t_s (k UInt32, n UInt8, `n.null` UInt8, `p.q` UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_s VALUES (1, 1, 7, 1), (2, 2, 8, 2);
CREATE TABLE d_s (k UInt32, n Nullable(UInt16), `n.null` UInt8, `p.q` UInt16) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_s);
SELECT k, n.null, bitNot(n), bitNot(p.q) FROM d_s WHERE n.null = 8 ORDER BY k;
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'n.null = 8'};
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'formatRowNoNewline(\'TSKV\', n) = \'n=1\' AND n.null = 7'}, serialize_query_plan = 0;
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'bitNot(p.q) > 65533'};
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'bitNot(`p.q`) > 65533'};
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'arrayExists(`p.q` -> bitNot(p.q) = 254, [toUInt8(k)]) AND bitNot(p.q) > 65532'};
SELECT k FROM d_s ORDER BY k SETTINGS additional_table_filters = {'d_s': 'arrayExists(`n.q` -> n.q = 1, [toUInt8(k)]) AND formatRowNoNewline(\'TSKV\', n) = \'n=1\''}, serialize_query_plan = 0;

SELECT 'after ALTER of the Distributed table';
CREATE TABLE da (k UInt32, n UInt8, dec Decimal(9, 2)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t8);
ALTER TABLE da MODIFY COLUMN n UInt16;
SELECT k, bitNot(n) FROM da ORDER BY k;

SELECT 'Merge and Buffer tables over it';
CREATE TABLE m16 (k UInt32, n UInt16) ENGINE = Merge(currentDatabase(), '^d1$');
CREATE TABLE m32 (k UInt32, n UInt32) ENGINE = Merge(currentDatabase(), '^d1$');
CREATE TABLE b16 (k UInt32, n UInt16, dec Decimal(18, 4)) ENGINE = Buffer(currentDatabase(), d1, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
SELECT k, bitNot(n) FROM m16 ORDER BY k;
SELECT k, bitNot(n) FROM m32 ORDER BY k;
SELECT k, bitNot(n) FROM b16 ORDER BY k;
SELECT k, n, bitNot(n) FROM b16 ORDER BY k;
SELECT k, n = 2 FROM b16 WHERE n = 2;
SELECT k, n FROM b16 ORDER BY k WITH FILL FROM 1 TO 4 INTERPOLATE (n AS bitNot(n));
CREATE TABLE b16_2 AS b16 ENGINE = Buffer(currentDatabase(), d2, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
SELECT max(n), sum(bitNot(n)) FROM b16_2;

SELECT 'a number comparison keeps the shard index';
SELECT k FROM d1 WHERE n = 2 SETTINGS force_data_skipping_indices = 'bf', use_skip_indexes = 1;
SELECT k FROM d2 WHERE n IN (2, 3) ORDER BY k SETTINGS force_data_skipping_indices = 'bf', use_skip_indexes = 1;

DROP TABLE b16_2;
DROP TABLE b16;
DROP TABLE m32;
DROP TABLE m16;
DROP TABLE da;
DROP TABLE d_s;
DROP TABLE t_s;
DROP TABLE d_arr2;
DROP TABLE d_arr;
DROP TABLE t_arr;
DROP TABLE d_a;
DROP TABLE t_a;
DROP TABLE d_fs;
DROP TABLE t_fs;
DROP TABLE t_r;
DROP TABLE t_u;
DROP TABLE t_i;
DROP TABLE d2;
DROP TABLE d1;
DROP TABLE t8;
