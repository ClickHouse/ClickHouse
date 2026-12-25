-- Aggregates used only in a HAVING with several conditions must be merged in the right order across shards.

SET enable_analyzer = 0;

DROP TABLE IF EXISTS t_having_order;
CREATE TABLE t_having_order (k UInt8, id UInt32, reason String, level Float64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_having_order SELECT number % 10, number % 1000, ['Evicted', 'Drain'][1 + number % 2], 0.5 + intDiv(number, 10) % 5 FROM numbers(10000);

SELECT k
FROM remote('127.0.0.{1,2}', currentDatabase(), t_having_order)
GROUP BY k
HAVING sum(level) > 1.5 AND max(id) > 0 AND min(level) < 0.6
ORDER BY k;

SELECT k
FROM remote('127.0.0.{1,2}', currentDatabase(), t_having_order)
GROUP BY k
HAVING uniqExactIf(id, reason = 'Drain') >= 0 AND max(level) > 0 AND uniqExactIf(id, reason = 'Evicted') >= 0
ORDER BY k;

DROP TABLE t_having_order;
