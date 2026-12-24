-- The `IN` and `NOT IN` rewrites must parse a string compared with a `DateTime` according to `cast_string_to_date_time_mode`.

DROP TABLE IF EXISTS t_06200;
CREATE TABLE t_06200 (d DateTime('UTC'), d64 DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO t_06200 VALUES ('2026-01-02 00:00:00', '2026-01-02 00:00:00');

SET enable_analyzer = 1;
SET cast_string_to_date_time_mode = 'best_effort';

SELECT count() FROM t_06200 WHERE d = '20260102' OR d = '20260103' OR d = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d = '20260102' OR d = '20260103' OR d = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 4;
SELECT count() FROM t_06200 WHERE d64 = '20260102' OR d64 = '20260103' OR d64 = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d = toNullable('20260102') OR d = toNullable('20260103') OR d = toNullable('20260104') SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d = toLowCardinality('20260102') OR d = toLowCardinality('20260103') OR d = toLowCardinality('20260104') SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d != '20260102' AND d != '20260103' AND d != '20260104' SETTINGS optimize_min_inequality_conjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d != '20260102' AND d != '20260103' AND d != '20260104' SETTINGS optimize_min_inequality_conjunction_chain_length = 4;

DROP TABLE t_06200;

-- `'20260102'` is the timestamp of `1970-08-23 11:48:22` for the basic parser, so the two `!=` must not be merged.
CREATE TABLE t_06200_ts (d DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_06200_ts VALUES ('1970-08-23 11:48:22');
SELECT count() FROM t_06200_ts WHERE d != '20260102' AND d != '1970-08-23 11:48:22' AND d != '20260103' AND d != '20260104' SETTINGS optimize_redundant_comparisons = 0, optimize_min_inequality_conjunction_chain_length = 3;
SELECT count() FROM t_06200_ts WHERE d != '20260102' AND d != '1970-08-23 11:48:22' AND d != '20260103' AND d != '20260104' SETTINGS optimize_redundant_comparisons = 1, optimize_min_inequality_conjunction_chain_length = 3;
DROP TABLE t_06200_ts;

-- The same inside a tuple.
CREATE TABLE t_06200_tuple (x Tuple(DateTime('UTC'), UInt8)) ENGINE = Memory;
INSERT INTO t_06200_tuple VALUES (('2026-01-02 00:00:00', 1));
SELECT count() FROM t_06200_tuple WHERE x = ('20260102', 1) OR x = ('20260103', 1) OR x = ('20260104', 1) SETTINGS optimize_min_equality_disjunction_chain_length = 4;
SELECT count() FROM t_06200_tuple WHERE x = ('20260102', 1) OR x = ('20260103', 1) OR x = ('20260104', 1) SETTINGS optimize_min_equality_disjunction_chain_length = 3;
DROP TABLE t_06200_tuple;
