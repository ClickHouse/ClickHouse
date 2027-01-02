-- A MATERIALIZE TTL that is still queued when the table loses its TTL must finish as a no-op
-- and must not block the mutations queued after it.

DROP TABLE IF EXISTS t_table_ttl;
DROP TABLE IF EXISTS t_column_ttl;

SELECT 'table TTL';

CREATE TABLE t_table_ttl (k UInt32, d DateTime('UTC'), v UInt8)
ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY;

SYSTEM STOP MERGES t_table_ttl;
INSERT INTO t_table_ttl SELECT number, if(number = 0, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC')), 0 FROM numbers(100);

ALTER TABLE t_table_ttl MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_table_ttl REMOVE TTL;
ALTER TABLE t_table_ttl MATERIALIZE TTL; -- { serverError INCORRECT_QUERY }
SYSTEM START MERGES t_table_ttl;

ALTER TABLE t_table_ttl UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 1, max_execution_time = 120;

SELECT count(), sum(v) FROM t_table_ttl;
SELECT countIf(d < '2001-01-01') FROM t_table_ttl;
SELECT command, is_done, latest_fail_reason FROM system.mutations
WHERE database = currentDatabase() AND table = 't_table_ttl' ORDER BY command;

SELECT 'column TTL';

CREATE TABLE t_column_ttl (k UInt32, d DateTime('UTC'), v UInt8, v2 UInt8 TTL d + INTERVAL 1 DAY)
ENGINE = MergeTree ORDER BY k;

SYSTEM STOP MERGES t_column_ttl;
INSERT INTO t_column_ttl SELECT number, if(number = 0, toDateTime('2000-01-01 00:00:00', 'UTC'), toDateTime('2100-01-01 00:00:00', 'UTC')), 0, 1 FROM numbers(100);

ALTER TABLE t_column_ttl MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_column_ttl MODIFY COLUMN v2 REMOVE TTL;
ALTER TABLE t_column_ttl MATERIALIZE TTL; -- { serverError INCORRECT_QUERY }
SYSTEM START MERGES t_column_ttl;

ALTER TABLE t_column_ttl UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 1, max_execution_time = 120;

SELECT count(), sum(v), sum(v2) FROM t_column_ttl;
SELECT command, is_done, latest_fail_reason FROM system.mutations
WHERE database = currentDatabase() AND table = 't_column_ttl' ORDER BY command;

DROP TABLE t_table_ttl;
DROP TABLE t_column_ttl;
