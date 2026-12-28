-- A change of the time zone of a subcolumn keeps a key that is the subcolumn itself, but not a key computed from it

DROP TABLE IF EXISTS t_sorting_expression;
DROP TABLE IF EXISTS t_partition_expression;
DROP TABLE IF EXISTS t_plain;

SET mutations_sync = 2;

CREATE TABLE t_sorting_expression (x Tuple(dt DateTime('UTC'), v UInt8))
ENGINE = MergeTree ORDER BY toHour(x.dt) SETTINGS index_granularity = 1;
INSERT INTO t_sorting_expression SELECT tuple(toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1) FROM numbers(24);

ALTER TABLE t_sorting_expression MODIFY COLUMN x Tuple(dt DateTime('Asia/Tokyo'), v UInt32); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_sorting_expression MODIFY COLUMN x Tuple(dt DateTime('UTC'), v UInt32);
SELECT countIf(toHour(x.dt) = 0) FROM t_sorting_expression;
SELECT count() FROM t_sorting_expression WHERE toHour(x.dt) = 0;

CREATE TABLE t_partition_expression (x Tuple(dt DateTime('UTC'), v UInt8))
ENGINE = MergeTree PARTITION BY toHour(x.dt) ORDER BY tuple();
INSERT INTO t_partition_expression SELECT tuple(toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1) FROM numbers(24);

ALTER TABLE t_partition_expression MODIFY COLUMN x Tuple(dt DateTime('Asia/Tokyo'), v UInt32); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_partition_expression MODIFY COLUMN x Tuple(dt DateTime('UTC'), v UInt32);
SELECT countIf(toHour(x.dt) = 0) FROM t_partition_expression;
SELECT count() FROM t_partition_expression WHERE toHour(x.dt) = 0;

-- the values and their order stay the same
CREATE TABLE t_plain (x Tuple(dt DateTime('UTC'), v UInt8))
ENGINE = MergeTree PARTITION BY x.dt ORDER BY x.dt SETTINGS index_granularity = 1;
INSERT INTO t_plain SELECT tuple(toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1) FROM numbers(24);

ALTER TABLE t_plain MODIFY COLUMN x Tuple(dt DateTime('Asia/Tokyo'), v UInt32);
SELECT x FROM t_plain WHERE x.dt = toDateTime('2026-01-01 09:00:00', 'Asia/Tokyo');
SELECT count() FROM t_plain WHERE x.dt >= toDateTime('2026-01-01 12:00:00', 'UTC');

DROP TABLE t_sorting_expression;
DROP TABLE t_partition_expression;
DROP TABLE t_plain;
