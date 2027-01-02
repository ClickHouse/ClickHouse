-- A later GROUP BY rollup rewrites the column an earlier rule measures, so the earlier rule's
-- persisted bound must cover the final row's value, not the intermediate output it computed.
DROP TABLE IF EXISTS t_ttl_group_by_rewritten;
CREATE TABLE t_ttl_group_by_rewritten (k UInt64, ts DateTime, ts2 DateTime, v UInt64)
ENGINE = MergeTree ORDER BY k
TTL ts GROUP BY k SET ts = max(ts) + INTERVAL 40 YEAR, v = sum(v),
    ts2 GROUP BY k SET ts = min(ts) - INTERVAL 20 YEAR, v = sum(v)
SETTINGS max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_ttl_group_by_rewritten VALUES (0, '2000-01-01 00:00:00', '2000-01-01 00:00:00', 1);
OPTIMIZE TABLE t_ttl_group_by_rewritten FINAL;
SELECT ts FROM t_ttl_group_by_rewritten;
SELECT group_by_ttl_info.expression, group_by_ttl_info.min, group_by_ttl_info.max
FROM system.parts
WHERE database = currentDatabase() AND table = 't_ttl_group_by_rewritten' AND active;
-- The bound covers the stored 2020 row, so the next merge rolls the row up again.
OPTIMIZE TABLE t_ttl_group_by_rewritten FINAL;
SELECT ts FROM t_ttl_group_by_rewritten;
SELECT group_by_ttl_info.expression, group_by_ttl_info.min, group_by_ttl_info.max
FROM system.parts
WHERE database = currentDatabase() AND table = 't_ttl_group_by_rewritten' AND active;
DROP TABLE t_ttl_group_by_rewritten;

-- The remaining case from the review: with ttl_group_by_only_fully_expired_parts the background
-- selector reads the corrected max, so the already-expired final row is scheduled again and the
-- due rollup runs without an explicit OPTIMIZE.
DROP TABLE IF EXISTS t_ttl_group_by_rewritten_bg;
CREATE TABLE t_ttl_group_by_rewritten_bg (k UInt64, ts DateTime, ts2 DateTime, v UInt64)
ENGINE = MergeTree ORDER BY k
TTL ts GROUP BY k SET ts = max(ts) + INTERVAL 40 YEAR, v = sum(v),
    ts2 GROUP BY k SET ts = min(ts) - INTERVAL 20 YEAR, v = sum(v)
SETTINGS max_number_of_merges_with_ttl_in_pool = 0, ttl_group_by_only_fully_expired_parts = 1,
         merge_with_ttl_timeout = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_ttl_group_by_rewritten_bg VALUES (0, '2000-01-01 00:00:00', '2000-01-01 00:00:00', 1);
OPTIMIZE TABLE t_ttl_group_by_rewritten_bg FINAL;
-- The persisted max is the final row's 2020, not the intermediate 2040 the first rule computed.
SELECT group_by_ttl_info.max FROM system.parts
WHERE database = currentDatabase() AND table = 't_ttl_group_by_rewritten_bg' AND active;
ALTER TABLE t_ttl_group_by_rewritten_bg MODIFY SETTING max_number_of_merges_with_ttl_in_pool = 100;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
-- The due background rollup moved the row to 2040 without an explicit OPTIMIZE.
SELECT ts FROM t_ttl_group_by_rewritten_bg;
DROP TABLE t_ttl_group_by_rewritten_bg;