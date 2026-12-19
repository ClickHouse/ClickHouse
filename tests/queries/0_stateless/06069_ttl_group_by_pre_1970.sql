-- A TTL GROUP BY merge of a part whose rows all expired before 1970 must mark the TTL finished, so the part is not selected for a TTL merge again.

DROP TABLE IF EXISTS t_ttl_group_by_pre_1970;
CREATE TABLE t_ttl_group_by_pre_1970 (k UInt8, d DateTime64(0, 'UTC'), v UInt64)
ENGINE = MergeTree ORDER BY (k, d)
TTL d + INTERVAL 1 DAY GROUP BY k SET v = sum(v)
SETTINGS merge_with_ttl_timeout = 0;
INSERT INTO t_ttl_group_by_pre_1970 VALUES (1, '1960-01-01 00:00:00', 1), (1, '1960-01-02 00:00:00', 2), (1, '1960-01-03 00:00:00', 4);
OPTIMIZE TABLE t_ttl_group_by_pre_1970 FINAL;
SELECT count(), sum(v) FROM t_ttl_group_by_pre_1970;
OPTIMIZE TABLE t_ttl_group_by_pre_1970 SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
DROP TABLE t_ttl_group_by_pre_1970;

-- A zero TTL never expires, so it must keep its row and its column values when it shares a part with pre-1970 TTLs.
DROP TABLE IF EXISTS t_ttl_zero_pre_1970;
CREATE TABLE t_ttl_zero_pre_1970 (id UInt8, d DateTime64(0, 'UTC'))
ENGINE = MergeTree ORDER BY id TTL d;
INSERT INTO t_ttl_zero_pre_1970 VALUES (1, '1960-01-01 00:00:00'), (2, '1970-01-01 00:00:00');
OPTIMIZE TABLE t_ttl_zero_pre_1970 FINAL;
SELECT id FROM t_ttl_zero_pre_1970 ORDER BY id;
DROP TABLE t_ttl_zero_pre_1970;

DROP TABLE IF EXISTS t_ttl_zero_pre_1970_column;
CREATE TABLE t_ttl_zero_pre_1970_column (id UInt8, d DateTime64(0, 'UTC'), s String TTL d)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_ttl_zero_pre_1970_column VALUES (1, '1960-01-01 00:00:00', 'a'), (2, '1970-01-01 00:00:00', 'b');
OPTIMIZE TABLE t_ttl_zero_pre_1970_column FINAL;
SELECT id, s FROM t_ttl_zero_pre_1970_column ORDER BY id;
DROP TABLE t_ttl_zero_pre_1970_column;
