-- The rewrite of an `OR` chain of `equals` into `IN` (and of an `AND` chain of `notEquals` into `NOT IN`) keeps a string
-- compared with a `DateTime` parsed as `cast_string_to_date_time_mode` says: the set would read '20260102' as a Unix timestamp.

DROP TABLE IF EXISTS t_06200;
CREATE TABLE t_06200 (d DateTime('UTC'), d64 DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO t_06200 VALUES ('2026-01-02 00:00:00', '2026-01-02 00:00:00');

SET enable_analyzer = 1;
SET cast_string_to_date_time_mode = 'best_effort';

SELECT count() FROM t_06200 WHERE d = '20260102' OR d = '20260103' OR d = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d = '20260102' OR d = '20260103' OR d = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 4;
SELECT count() FROM t_06200 WHERE d64 = '20260102' OR d64 = '20260103' OR d64 = '20260104' SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d != '20260102' AND d != '20260103' AND d != '20260104' SETTINGS optimize_min_inequality_conjunction_chain_length = 3;
SELECT count() FROM t_06200 WHERE d != '20260102' AND d != '20260103' AND d != '20260104' SETTINGS optimize_min_inequality_conjunction_chain_length = 4;

DROP TABLE t_06200;
