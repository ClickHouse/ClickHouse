-- Tags: shard

-- `Merge` tables whose children differ from the declared columns in other ways than in
-- 06134_merge_table_cast_columns_in_children. Where the casts cannot read a child the way the default read does,
-- the `Merge` table keeps the default read, and otherwise the children evaluate the query in the `Merge` types. Either
-- way, every answer must be the same as without `merge_table_cast_columns_in_children`. Without a conversion that breaks
-- the order, the setting changes nothing.

-- The order-breaking column is an `ALIAS` in the child, which the cast does not cover.
CREATE TABLE t_alias (ts DateTime64(9, 'UTC'), n UInt64, a DateTime64(9, 'UTC') ALIAS ts) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_alias SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), number FROM numbers(100);
CREATE TABLE dist_alias AS t_alias ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_alias);
CREATE TABLE m_alias (ts DateTime64(9, 'UTC'), n UInt64, a DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^dist_alias$');

-- A local child with an `ALIAS` column next to a `Distributed` sibling: the alias is evaluated over the child's
-- output, which holds its inputs only after a `FetchColumns` read, so this `Merge` table keeps the default read.
CREATE TABLE t_al (ts DateTime64(9, 'UTC'), n UInt8, a UInt8 ALIAS n) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_al VALUES ('2026-01-01 00:00:00.000250000', 1), ('2026-01-01 00:00:01', 2);
CREATE TABLE dist_al (ts DateTime64(3, 'UTC'), n UInt8, a UInt8) ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_al);
CREATE TABLE m_al (ts DateTime64(3, 'UTC'), n UInt8, a UInt8) ENGINE = Merge(currentDatabase(), '^(t_al|dist_al)$');

-- A local child whose unnamed tuples have fewer elements: the default read pads them by position, which a cast
-- cannot, so this `Merge` table keeps the default read.
CREATE TABLE t_tup_old (ts DateTime64(9, 'UTC'), a Tuple(UInt8), b Array(Tuple(UInt8)), c Map(String, Tuple(UInt8))) ENGINE = MergeTree ORDER BY ts;
CREATE TABLE t_tup_new (ts DateTime64(3, 'UTC'), a Tuple(UInt8, String), b Array(Tuple(UInt8, String)), c Map(String, Tuple(UInt8, String))) ENGINE = MergeTree ORDER BY ts;
INSERT INTO t_tup_old VALUES ('2026-01-01 00:00:00.000250000', (7), [(1)], {'k': (2)});
INSERT INTO t_tup_new VALUES ('2026-01-01 00:00:01', (8, 'x'), [(3, 'y')], {'k': (4, 'z')});
CREATE TABLE dist_tup_new AS t_tup_new ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_tup_new);
CREATE TABLE m_tup (ts DateTime64(3, 'UTC'), a Tuple(UInt8, String), b Array(Tuple(UInt8, String)), c Map(String, Tuple(UInt8, String)))
    ENGINE = Merge(currentDatabase(), '^(t_tup_old|dist_tup_new)$');

-- An `ALIAS` column of the `Merge` table itself, over the order-breaking column: the casts do not reach into its
-- expression, so this `Merge` table keeps the default read.
CREATE TABLE t_ns (ts DateTime64(9, 'UTC'), n UInt64, c String) ENGINE = MergeTree ORDER BY (ts, c);
INSERT INTO t_ns SELECT toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), number, if(number % 2, 'a', 'b') FROM numbers(1000);
CREATE TABLE dist_ns AS t_ns ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_ns);
CREATE TABLE m_ma (ts DateTime64(3, 'UTC'), n UInt64, a String ALIAS toString(ts)) ENGINE = Merge(currentDatabase(), '^dist_ns$');

-- A `Merge` table under a `Merge` table, directly and through `Alias` and `Buffer`, with an order-breaking conversion
-- below it and an order-preserving one above it: the tables under a `Merge` table are read without the setting.
CREATE TABLE t_nested (n Int16) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_nested VALUES (1);
CREATE TABLE dist_nested AS t_nested ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_nested);
CREATE TABLE m_inner (n UInt8) ENGINE = Merge(currentDatabase(), '^dist_nested$');
CREATE TABLE alias_inner ENGINE = Alias('m_inner');
CREATE TABLE buffer_inner (n UInt8) ENGINE = Buffer(currentDatabase(), m_inner, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
CREATE TABLE m_outer (n UInt64) ENGINE = Merge(currentDatabase(), '^m_inner$');
CREATE TABLE m_outer_alias (n UInt64) ENGINE = Merge(currentDatabase(), '^alias_inner$');
CREATE TABLE m_outer_buffer (n UInt64) ENGINE = Merge(currentDatabase(), '^buffer_inner$');

-- A local child that lacks a column the `Merge` table declares, next to a `Distributed` sibling: it would fold an
-- expression over that column into a constant it does not return, so this `Merge` table keeps the default read.
CREATE TABLE t_missing_old (n Int16) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_missing_old VALUES (2);
CREATE TABLE t_missing_new (n UInt8, b Int64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_missing_new VALUES (1, 10);
CREATE TABLE dist_missing_new AS t_missing_new ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_missing_new);
CREATE TABLE m_missing (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^(t_missing_old|dist_missing_new)$');

-- Columns that differ only in `LowCardinality`, on their own, in a tuple and in the keys of a map, next to an
-- order-breaking one: functions such as `lowCardinalityIndices` and `toTypeName` tell such types apart, so they are cast too.
CREATE TABLE t_lc (n Int16, s String, t Tuple(s String), mm Map(LowCardinality(String), String)) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_lc SELECT 1, 'x', tuple('y'), map('k', 'v');
CREATE TABLE dist_lc AS t_lc ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_lc);
CREATE TABLE m_lc (n UInt8, s LowCardinality(String), t Tuple(s LowCardinality(String)), mm Map(String, String))
    ENGINE = Merge(currentDatabase(), '^dist_lc$');

-- A `Distributed` child that declares other types than the table it reads stores, `UInt8` for `Int64` and `DateTime64(3)`,
-- the `Merge` type, for `DateTime64(9)`: the default read converts the values of that table straight to the `Merge`
-- types, so a remote child casts every column to them. `k` breaks the order.
CREATE TABLE t_decl_leaf (n Int64, k Int16, ts DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_decl_leaf VALUES (300, 1, '2026-01-01 00:00:00.000250000');
CREATE TABLE dist_decl (n UInt8, k Int16, ts DateTime64(3, 'UTC')) ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_decl_leaf);
CREATE TABLE m_decl (n Int64, k UInt8, ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^dist_decl$');

-- No conversion breaks the order, and a local child lacks a column, next to a `Distributed` sibling.
CREATE TABLE t_nd_old (n UInt8) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_nd_old VALUES (2);
CREATE TABLE m_nd (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^(t_nd_old|dist_missing_new)$');

-- No conversion breaks the order, and a local child has narrower types, next to a `Distributed` sibling.
CREATE TABLE t_op (n UInt8, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_op VALUES (200, '2026-01-01 00:00:00');
CREATE TABLE t_op_leaf (n UInt16, ts DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_op_leaf VALUES (1, '2026-01-01 00:00:01');
CREATE TABLE dist_op AS t_op_leaf ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_op_leaf);
CREATE TABLE m_op (n UInt16, ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^(t_op|dist_op)$');

-- A `JSON` column, whose paths are subcolumns that its type does not list.
CREATE TABLE t_json (id UInt64, ts DateTime64(9, 'UTC'), j JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json SELECT number, toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000), toJSONString(map('b', toString(number))) FROM numbers(10);
CREATE TABLE dist_json AS t_json ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_json);
CREATE TABLE m_json (id UInt64, ts DateTime64(3, 'UTC'), j JSON) ENGINE = Merge(currentDatabase(), '^dist_json$');

-- A `DateTime` without a time zone, which has the time zone of the server, next to an order-breaking column.
CREATE TABLE t_tz (n UInt64, ts DateTime, x DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_tz SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 60, toDateTime64('2026-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 250000) FROM numbers(100);
CREATE TABLE dist_tz AS t_tz ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_tz);
CREATE TABLE m_tz (n UInt64, ts DateTime, x DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^dist_tz$');

-- A local child whose columns differ from the `Merge` types only in a custom name or a time zone, next to a `Distributed`
-- sibling and an order-breaking column.
CREATE TABLE t_cn (ts DateTime64(9, 'UTC'), n UInt64, b UInt8, g Ring, z DateTime('Asia/Tokyo')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_cn VALUES ('2026-01-01 00:00:00.000250000', 1, 1, [(0, 0), (1, 0), (1, 1)], '2026-01-01 00:00:00');
CREATE TABLE t_cn_leaf (ts DateTime64(3, 'UTC'), n UInt64, b Bool, g LineString, z DateTime('UTC')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_cn_leaf VALUES ('2026-01-01 00:00:01', 2, true, [(0, 0), (1, 0), (1, 1)], '2026-01-01 00:00:00');
CREATE TABLE dist_cn AS t_cn_leaf ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_cn_leaf);
CREATE TABLE m_cn (ts DateTime64(3, 'UTC'), n UInt64, b Bool, g LineString, z DateTime('UTC')) ENGINE = Merge(currentDatabase(), '^(t_cn|dist_cn)$');

-- Values out of the range of the declared types: the casts convert them as `date_time_overflow_behavior` says, and the
-- default read saturates them.
CREATE TABLE t_range (n UInt64, d Date32, dt DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_range VALUES (1, '1960-05-17', '1965-03-01 12:00:00');
CREATE TABLE dist_range AS t_range ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_range);
CREATE TABLE m_range (n UInt64, d Date, dt DateTime('UTC')) ENGINE = Merge(currentDatabase(), '^dist_range$');

SELECT '-- default: the children only return their columns';
SET merge_table_cast_columns_in_children = 0;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_lc ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT k FROM m_decl ORDER BY k DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id FROM m_json ORDER BY id DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_tz ORDER BY n DESC LIMIT 2 SETTINGS session_timezone = '') WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_cn ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_range ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'an ALIAS column, a tuple padded by position, a missing column or a cast in the query keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_alias ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_al ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_tup ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_ma ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_missing ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id, _CAST(j.b, 'Dynamic') FROM m_json ORDER BY id DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'so does session_timezone with a DateTime without a time zone';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_tz ORDER BY n DESC LIMIT 2 SETTINGS session_timezone = 'Pacific/Chatham') WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'no conversion breaks the order: the setting changes nothing';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_nd ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_op ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m_al WHERE a = 1;
SELECT sum(a), count() FROM m_al;
SELECT a, n FROM m_al ORDER BY a, n;
SELECT a, b, c FROM m_tup ORDER BY ts;
SELECT toString(ts), a FROM m_tup ORDER BY a;
SELECT count() FROM m_ma WHERE a = '2026-01-01 00:00:00.000';
SELECT a, count() FROM m_ma GROUP BY a ORDER BY a LIMIT 2;
SELECT count() FROM m_outer WHERE bitNot(n) > 1000;
SELECT count() FROM m_outer_alias WHERE bitNot(n) > 1000;
SELECT count() FROM m_outer_buffer WHERE bitNot(n) > 1000;
SELECT n, b + 1 FROM m_missing ORDER BY n;
SELECT n, b FROM m_missing ORDER BY n;
SELECT b, count() FROM m_missing GROUP BY b ORDER BY b;
SELECT s, lowCardinalityIndices(s) > 0, toTypeName(s) FROM m_lc;
SELECT lowCardinalityIndices(t.s) > 0, toTypeName(t), toTypeName(mm), mm['k'] FROM m_lc;
SELECT count() FROM m_decl WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS prefer_localhost_replica = 0;
SELECT toString(ts), n, toString(n), k FROM m_decl SETTINGS prefer_localhost_replica = 0;
SELECT toString(ts), n, toString(n), k FROM m_decl SETTINGS prefer_localhost_replica = 1;
SELECT k, n FROM (SELECT k, n FROM m_decl ORDER BY k WITH FILL FROM 0 TO 3 INTERPOLATE (n AS n + 1)) ORDER BY k, n SETTINGS prefer_localhost_replica = 0;
SELECT id, j.b, _CAST(j.b, 'Dynamic') FROM m_json ORDER BY ts, id LIMIT 3;
SELECT arraySort(groupUniqArray(toHour(ts))) = (SELECT arraySort(groupUniqArray(toHour(ts))) FROM t_tz) FROM m_tz SETTINGS session_timezone = 'Pacific/Chatham';
SELECT n, toString(b), wkt(g), toString(z) FROM m_cn ORDER BY n;
SELECT n, d, dt FROM m_range WHERE d < '2000-01-01' SETTINGS date_time_overflow_behavior = 'saturate';

SELECT '-- cast: the children evaluate the query in the `Merge` types, and every answer is the same';
SET merge_table_cast_columns_in_children = 1;
SELECT 'children process the query';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_lc ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT k FROM m_decl ORDER BY k DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id FROM m_json ORDER BY id DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_tz ORDER BY n DESC LIMIT 2 SETTINGS session_timezone = '') WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_cn ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_range ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'an ALIAS column, a tuple padded by position, a missing column or a cast in the query keeps the default';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_alias ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_al ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_tup ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT ts FROM m_ma ORDER BY ts DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_missing ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT id, _CAST(j.b, 'Dynamic') FROM m_json ORDER BY id DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'so does session_timezone with a DateTime without a time zone';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_tz ORDER BY n DESC LIMIT 2 SETTINGS session_timezone = 'Pacific/Chatham') WHERE explain ILIKE '%Merge sorted streams%';
SELECT 'no conversion breaks the order: the setting changes nothing';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_nd ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() > 0 FROM (EXPLAIN PLAN sorting = 1 SELECT n FROM m_op ORDER BY n DESC LIMIT 2) WHERE explain ILIKE '%Merge sorted streams%';
SELECT count() FROM m_al WHERE a = 1;
SELECT sum(a), count() FROM m_al;
SELECT a, n FROM m_al ORDER BY a, n;
SELECT a, b, c FROM m_tup ORDER BY ts;
SELECT toString(ts), a FROM m_tup ORDER BY a;
SELECT count() FROM m_ma WHERE a = '2026-01-01 00:00:00.000';
SELECT a, count() FROM m_ma GROUP BY a ORDER BY a LIMIT 2;
SELECT count() FROM m_outer WHERE bitNot(n) > 1000;
SELECT count() FROM m_outer_alias WHERE bitNot(n) > 1000;
SELECT count() FROM m_outer_buffer WHERE bitNot(n) > 1000;
SELECT n, b + 1 FROM m_missing ORDER BY n;
SELECT n, b FROM m_missing ORDER BY n;
SELECT b, count() FROM m_missing GROUP BY b ORDER BY b;
SELECT s, lowCardinalityIndices(s) > 0, toTypeName(s) FROM m_lc;
SELECT lowCardinalityIndices(t.s) > 0, toTypeName(t), toTypeName(mm), mm['k'] FROM m_lc;
SELECT count() FROM m_decl WHERE toString(ts) = '2026-01-01 00:00:00.000' SETTINGS prefer_localhost_replica = 0;
SELECT toString(ts), n, toString(n), k FROM m_decl SETTINGS prefer_localhost_replica = 0;
SELECT toString(ts), n, toString(n), k FROM m_decl SETTINGS prefer_localhost_replica = 1;
SELECT k, n FROM (SELECT k, n FROM m_decl ORDER BY k WITH FILL FROM 0 TO 3 INTERPOLATE (n AS n + 1)) ORDER BY k, n SETTINGS prefer_localhost_replica = 0;
SELECT id, j.b, _CAST(j.b, 'Dynamic') FROM m_json ORDER BY ts, id LIMIT 3;
SELECT arraySort(groupUniqArray(toHour(ts))) = (SELECT arraySort(groupUniqArray(toHour(ts))) FROM t_tz) FROM m_tz SETTINGS session_timezone = 'Pacific/Chatham';
SELECT n, toString(b), wkt(g), toString(z) FROM m_cn ORDER BY n;
SELECT n, d, dt FROM m_range WHERE d < '2000-01-01' SETTINGS date_time_overflow_behavior = 'saturate';
