-- Tags: shard

-- A `Distributed` child makes a `Merge` read run the query in the children. A query over a column whose type differs
-- between a child and the `Merge` table must give the result of its subquery form, which reads the columns and converts
-- them first. Most queries are followed by that form.

DROP TABLE IF EXISTS r_m;
DROP TABLE IF EXISTS r_dist2_b;
DROP TABLE IF EXISTS r_dist_b;
DROP TABLE IF EXISTS r_dist_a;
DROP TABLE IF EXISTS r_b;
DROP TABLE IF EXISTS r_a;

CREATE TABLE r_a (a UInt8, n Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE r_b (n UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO r_a VALUES (5, NULL), (6, 7);
INSERT INTO r_b VALUES (1), (2);
CREATE TABLE r_dist_a AS r_a ENGINE = Distributed(test_shard_localhost, currentDatabase(), r_a);
CREATE TABLE r_dist_b AS r_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), r_b);
CREATE TABLE r_dist2_b AS r_b ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), r_b);
CREATE TABLE r_m (n Nullable(UInt8)) ENGINE = Merge(currentDatabase(), '^r_(a|dist_b)$');

SELECT 'a|dist_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM merge(currentDatabase(), '^r_(a|dist_b)$');
SELECT 'a|dist_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM (SELECT n FROM merge(currentDatabase(), '^r_(a|dist_b)$'));
SELECT 'dist_a|b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM merge(currentDatabase(), '^r_(dist_a|b)$');
SELECT 'dist_a|b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM (SELECT n FROM merge(currentDatabase(), '^r_(dist_a|b)$'));
SELECT 'a|dist2_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM merge(currentDatabase(), '^r_(a|dist2_b)$');
SELECT 'a|dist2_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM (SELECT n FROM merge(currentDatabase(), '^r_(a|dist2_b)$'));
SELECT 'dist_a|dist_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM merge(currentDatabase(), '^r_dist_(a|b)$');
SELECT 'dist_a|dist_b', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM (SELECT n FROM merge(currentDatabase(), '^r_dist_(a|b)$'));
SELECT 'Merge table', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM r_m;
SELECT 'Merge table', min(n), max(n), sum(n), count(n), count(), arraySort(groupArray(n)), uniqExact(n) FROM (SELECT n FROM r_m);

SELECT 'GROUP BY', n, count(), min(a) FROM merge(currentDatabase(), '^r_(a|dist_b)$') GROUP BY n ORDER BY n;
SELECT 'GROUP BY', n, count(), min(a) FROM (SELECT n, a FROM merge(currentDatabase(), '^r_(a|dist_b)$')) GROUP BY n ORDER BY n;
SELECT 'ROLLUP', n, count(), min(a) FROM merge(currentDatabase(), '^r_(a|dist_b)$') GROUP BY ROLLUP(n) ORDER BY n, count();
SELECT 'ROLLUP', n, count(), min(a) FROM (SELECT n, a FROM merge(currentDatabase(), '^r_(a|dist_b)$')) GROUP BY ROLLUP(n) ORDER BY n, count();
SELECT 'WHERE', min(n), count() FROM merge(currentDatabase(), '^r_(a|dist_b)$') WHERE n >= 1;
SELECT 'WHERE', min(n), count() FROM (SELECT n FROM merge(currentDatabase(), '^r_(a|dist_b)$')) WHERE n >= 1;

SELECT 'serialize_query_plan', min(n), count() FROM merge(currentDatabase(), '^r_(a|dist_b)$') SETTINGS serialize_query_plan = 1;
SELECT 'prefer_localhost_replica = 0', min(n), count() FROM merge(currentDatabase(), '^r_(a|dist_b)$') SETTINGS prefer_localhost_replica = 0;
SELECT 'prefer_localhost_replica = 0', min(n), count() FROM (SELECT n FROM merge(currentDatabase(), '^r_(a|dist_b)$')) SETTINGS prefer_localhost_replica = 0;

DROP TABLE IF EXISTS s_m;
DROP TABLE IF EXISTS s_dist_b;
DROP TABLE IF EXISTS s_b;
DROP TABLE IF EXISTS s_a;
DROP TABLE IF EXISTS p_m;
DROP TABLE IF EXISTS p_dist_b;
DROP TABLE IF EXISTS p_b;
DROP TABLE IF EXISTS p_a;
DROP TABLE IF EXISTS q2_m;
DROP TABLE IF EXISTS q2_dist_c;
DROP TABLE IF EXISTS q2_c;
DROP TABLE IF EXISTS q2_a;
DROP TABLE IF EXISTS q_m1;
DROP TABLE IF EXISTS q_mcl;
DROP TABLE IF EXISTS q_mc;
DROP TABLE IF EXISTS q_m_in;
DROP TABLE IF EXISTS q_dist_e;
DROP TABLE IF EXISTS q_dist_b;
DROP TABLE IF EXISTS q_dist_a;
DROP TABLE IF EXISTS q_e;
DROP TABLE IF EXISTS q_b;
DROP TABLE IF EXISTS q_a;

CREATE TABLE q_a (n UInt16) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE q_b (n UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO q_a VALUES (300);
INSERT INTO q_b VALUES (1), (2);
CREATE TABLE q_e (n UInt8, k UInt8 ALIAS n) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO q_e VALUES (4), (5);
CREATE TABLE q_dist_a AS q_a ENGINE = Distributed(test_shard_localhost, currentDatabase(), q_a);
CREATE TABLE q_dist_b AS q_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), q_b);
CREATE TABLE q_dist_e AS q_e ENGINE = Distributed(test_shard_localhost, currentDatabase(), q_e);
CREATE TABLE q_m_in ENGINE = Merge(currentDatabase(), '^q_dist_b$');
CREATE TABLE q_mc (n UInt16) ENGINE = Merge(currentDatabase(), '^q_(a|dist_b)$');
CREATE TABLE q_mcl (n UInt16) ENGINE = Merge(currentDatabase(), '^q_(b|dist_a)$');
CREATE TABLE q_m1 (n UInt16) ENGINE = Merge(currentDatabase(), '^q_dist_b$');
CREATE TABLE q2_a (n UInt8, m UInt16) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE q2_c (n UInt16, m UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO q2_a VALUES (1, 1), (2, 2);
INSERT INTO q2_c VALUES (300, 1);
CREATE TABLE q2_dist_c AS q2_c ENGINE = Distributed(test_shard_localhost, currentDatabase(), q2_c);
CREATE TABLE q2_m (n UInt16, m UInt16) ENGINE = Merge(currentDatabase(), '^q2_(a|dist_c)$');
CREATE TABLE p_a (d Decimal(9, 2)) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 8;
CREATE TABLE p_b (d Decimal(18, 2)) ENGINE = MergeTree ORDER BY d;
INSERT INTO p_a SELECT number / 100 FROM numbers(1000);
INSERT INTO p_b VALUES (0.05);
CREATE TABLE p_dist_b AS p_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), p_b);
CREATE TABLE p_m (d Decimal(18, 2)) ENGINE = Merge(currentDatabase(), '^p_(a|dist_b)$');
CREATE TABLE s_a (n UInt16, INDEX i n TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8;
CREATE TABLE s_b (n UInt8, INDEX i n TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8;
INSERT INTO s_a SELECT number FROM numbers(100);
INSERT INTO s_b SELECT number FROM numbers(100);
CREATE TABLE s_dist_b AS s_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), s_b);
CREATE TABLE s_m (n UInt16) ENGINE = Merge(currentDatabase(), '^s_(a|dist_b)$');

SELECT 'UInt16', min(n), max(n), sum(n), count() FROM merge(currentDatabase(), '^q_(a|dist_b)$');
SELECT 'UInt16', min(n), max(n), sum(n), count() FROM (SELECT n FROM merge(currentDatabase(), '^q_(a|dist_b)$'));
SELECT 'nested Merge', min(n), max(n), sum(n), count() FROM merge(currentDatabase(), '^q_(a|m_in)$');
SELECT 'nested Merge', min(n), max(n), sum(n), count() FROM (SELECT n FROM merge(currentDatabase(), '^q_(a|m_in)$'));
SELECT 'ALIAS not read', min(n), max(n), sum(n), count() FROM merge(currentDatabase(), '^q_(a|dist_e)$');
SELECT 'ALIAS not read', min(n), max(n), sum(n), count() FROM (SELECT n FROM merge(currentDatabase(), '^q_(a|dist_e)$'));
SELECT 'GROUP BY key aggregate', n, max(n), max(bitNot(n)) FROM q_mc GROUP BY n ORDER BY n SETTINGS optimize_aggregators_of_group_by_keys = 0;
SELECT 'GROUP BY key aggregate', n, max(n), max(bitNot(n)) FROM q_mc GROUP BY n ORDER BY n SETTINGS optimize_aggregators_of_group_by_keys = 1;
SELECT 'GROUP BY key aggregate', n, max(n), max(bitNot(n)) FROM (SELECT n FROM q_mc) GROUP BY n ORDER BY n;
SELECT 'expression argument', maxIntersections(n, bitNot(n)), min(n) FROM q_mc;
SELECT 'expression argument', min(n), maxIntersections(n, bitNot(n)) FROM q_mc;
SELECT 'expression argument', maxIntersections(n, bitNot(n)), min(n) FROM (SELECT n FROM q_mc);
SELECT 'expression argument alone', maxIntersections(n, bitNot(n)) FROM q_mc;
SELECT 'expression argument alone', maxIntersections(n, bitNot(n)) FROM (SELECT n FROM q_mc);
SELECT 'conditional', minIf(n, n > 1) FROM q_mc;
SELECT 'conditional', minIf(n, n > 1) FROM (SELECT n FROM q_mc);
SELECT 'expression only', max(bitNot(n)) FROM q_mc;
SELECT 'expression only', max(bitNot(n)) FROM (SELECT n FROM q_mc);
SELECT 'argument of another type', maxIntersections(n, toUInt16(400)), min(n) FROM q_mc;
SELECT 'argument of another type', min(n), maxIntersections(n, toUInt16(400)) FROM q_mc;
SELECT 'argument of another type', maxIntersections(n, toUInt16(400)), min(n) FROM (SELECT n FROM q_mc);
SELECT 'argument of another type alone', maxIntersections(n, toUInt16(400)) FROM q_mc;
SELECT 'argument of another type alone', maxIntersections(n, toUInt16(400)) FROM (SELECT n FROM q_mc);
-- The oracle of a filter keeps it on the initiator, after the conversion.
SELECT 'type-dependent filter', min(n), count() FROM q_mc WHERE bitNot(n) > 65000;
SELECT 'type-dependent filter', min(n), count() FROM (SELECT n FROM q_mc) WHERE bitNot(n) > 65000 SETTINGS query_plan_filter_push_down = 0;
SELECT 'type-dependent key', bitNot(n) % 7 AS k, min(n) FROM q_mc GROUP BY k ORDER BY k;
SELECT 'type-dependent key', bitNot(n) % 7 AS k, min(n) FROM (SELECT n FROM q_mc) GROUP BY k ORDER BY k;
SELECT 'other drifted column', min(n), count() FROM q2_m WHERE bitNot(m) > 65000;
SELECT 'other drifted column', min(n), count() FROM (SELECT n, m FROM q2_m) WHERE bitNot(m) > 65000 SETTINGS query_plan_filter_push_down = 0;
-- A row read through a child that runs the query computes in the Merge type too.
SELECT 'rows', n FROM q_mc WHERE bitNot(n) > 65000 ORDER BY n;
SELECT 'rows', n FROM (SELECT n FROM q_mc) WHERE bitNot(n) > 65000 ORDER BY n SETTINGS query_plan_filter_push_down = 0;
SELECT 'rows prefer_localhost_replica = 0', n FROM q_mc WHERE bitNot(n) > 65000 ORDER BY n SETTINGS prefer_localhost_replica = 0;
SELECT 'projection', n, bitNot(n) FROM q_mc ORDER BY n;
SELECT 'projection', n, bitNot(n) FROM (SELECT n FROM q_mc) ORDER BY n;
SELECT 'ORDER BY LIMIT', n FROM q_mc ORDER BY bitNot(n) DESC LIMIT 2;
SELECT 'ORDER BY LIMIT', n FROM (SELECT n FROM q_mc) ORDER BY bitNot(n) DESC LIMIT 2;
SELECT 'local child rows', n FROM q_mcl WHERE bitNot(n) > 65000 ORDER BY n;
SELECT 'local child rows', n FROM (SELECT n FROM q_mcl) WHERE bitNot(n) > 65000 ORDER BY n SETTINGS query_plan_filter_push_down = 0;
SELECT 'single child', n, bitNot(n) FROM q_m1 WHERE bitNot(n) > 65000 ORDER BY n;
SELECT 'single child', n, bitNot(n) FROM (SELECT n FROM q_m1) WHERE bitNot(n) > 65000 ORDER BY n SETTINGS query_plan_filter_push_down = 0;
SELECT 'number comparison', min(n), countIf(bitNot(n) > 65300) FROM q_mc WHERE n < 1000;
SELECT 'number comparison', min(n), countIf(bitNot(n) > 65300) FROM (SELECT n FROM q_mc) WHERE n < 1000 SETTINGS query_plan_filter_push_down = 0;
SELECT 'comparison in an aggregate', max(n = 1), countIf(n > 5) FROM r_m;
SELECT 'comparison in an aggregate', max(n = 1), countIf(n > 5) FROM (SELECT n FROM r_m);
-- A comparison of integers keeps the child query, and with it the skip index analysis.
SELECT 'skip index', count() FROM s_m WHERE n = 7 SETTINGS force_data_skipping_indices = 'i', use_skip_indexes = 1;
-- A `Decimal` compares with an integer in its own width, which the narrower child type overflows.
SELECT 'Decimal bound', count() FROM p_m WHERE d < 3000000000;
SELECT 'Decimal bound', count() FROM (SELECT d FROM p_m) WHERE d < 3000000000 SETTINGS query_plan_filter_push_down = 0;
SELECT 'Decimal bound unchecked', count() FROM p_m WHERE d < 3000000000 SETTINGS decimal_check_overflow = 0;
SELECT 'Decimal bound unchecked', count() FROM (SELECT d FROM p_m) WHERE d < 3000000000 SETTINGS query_plan_filter_push_down = 0, decimal_check_overflow = 0;
-- A filter comparison that an alias shares with another clause is computed in the `Merge` type there.
SELECT 'alias in GROUP BY', n > 1 AS p, count() FROM q_mc WHERE p GROUP BY p;
SELECT 'alias in GROUP BY', n > 1 AS p, count() FROM (SELECT n FROM q_mc) WHERE p GROUP BY p SETTINGS query_plan_filter_push_down = 0;
WITH n > 1 AS p SELECT 'alias in an aggregate', min(p), count() FROM r_m WHERE p;
WITH n > 1 AS p SELECT 'alias in an aggregate', min(p), count() FROM (SELECT n FROM r_m) WHERE p SETTINGS query_plan_filter_push_down = 0;

-- A query that passes a drifted column to the internal `_CAST` to its `Merge` type reads the columns first.
SELECT '_CAST', min(n), min(_CAST(n, 'UInt16')), count() FROM q_mc;
SELECT '_CAST', min(n), min(_CAST(n, 'UInt16')), count() FROM (SELECT n FROM q_mc);
SELECT '_CAST rows', n, _CAST(n, 'UInt16') FROM q_mc ORDER BY n;
SELECT '_CAST rows', n, _CAST(n, 'UInt16') FROM (SELECT n FROM q_mc) ORDER BY n;
SELECT '_CAST other type', min(n), min(_CAST(n, 'UInt32')), count() FROM q_mc;
SELECT '_CAST other type', min(n), min(_CAST(n, 'UInt32')), count() FROM (SELECT n FROM q_mc);
SELECT '_CAST local', min(n), min(_CAST(n, 'UInt16')), count() FROM q_mcl;
SELECT '_CAST local', min(n), min(_CAST(n, 'UInt16')), count() FROM (SELECT n FROM q_mcl);
SELECT '_CAST local rows', n, _CAST(n, 'UInt16') FROM q_mcl ORDER BY n;
SELECT '_CAST local rows', n, _CAST(n, 'UInt16') FROM (SELECT n FROM q_mcl) ORDER BY n;
SELECT '_CAST and expression', _CAST(n, 'UInt16'), bitNot(n) FROM q_mc ORDER BY 2;
SELECT '_CAST and expression', _CAST(n, 'UInt16'), bitNot(n) FROM (SELECT n FROM q_mc) ORDER BY 2;

DROP TABLE s_m;
DROP TABLE s_dist_b;
DROP TABLE s_b;
DROP TABLE s_a;
DROP TABLE p_m;
DROP TABLE p_dist_b;
DROP TABLE p_b;
DROP TABLE p_a;
DROP TABLE q2_m;
DROP TABLE q2_dist_c;
DROP TABLE q2_c;
DROP TABLE q2_a;
DROP TABLE q_m1;
DROP TABLE q_mcl;
DROP TABLE q_mc;
DROP TABLE q_m_in;
DROP TABLE q_dist_e;
DROP TABLE q_dist_b;
DROP TABLE q_dist_a;
DROP TABLE q_e;
DROP TABLE q_b;
DROP TABLE q_a;
DROP TABLE r_m;
DROP TABLE r_dist2_b;
DROP TABLE r_dist_b;
DROP TABLE r_dist_a;
DROP TABLE r_b;
DROP TABLE r_a;
