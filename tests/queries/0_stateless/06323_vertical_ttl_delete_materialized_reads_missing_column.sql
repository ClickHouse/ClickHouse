-- A TTL merge fills a column that no source part stores with its default, and the TTL step recomputes the
-- `MATERIALIZED` columns that read it. A vertical merge gathers them outside the TTL step, so such a merge stays
-- horizontal and gives the rows of the same parts merged horizontally (`*_h` tables).

SET optimize_throw_if_noop = 1;
SYSTEM FLUSH LOGS part_log;

DROP TABLE IF EXISTS t_rows_ttl;
DROP TABLE IF EXISTS t_rows_ttl_h;
DROP TABLE IF EXISTS t_where_ttl;
DROP TABLE IF EXISTS t_where_ttl_h;
DROP TABLE IF EXISTS t_control;
DROP VIEW IF EXISTS merged_parts;

-- One row per active part, with the algorithm of the merge that wrote it.
CREATE VIEW merged_parts AS
SELECT p.table AS table, p.rows AS rows, l.merge_algorithm AS merge_algorithm
FROM system.parts AS p
LEFT JOIN (SELECT table, part_name, merge_algorithm FROM system.part_log WHERE database = currentDatabase() AND event_type = 'MergeParts') AS l
    ON p.table = l.table AND p.name = l.part_name
WHERE p.database = currentDatabase() AND p.active;

-- (i) A rows TTL; `m` reads `a`, which no part stores and which has no default.
-- `max_bytes_to_merge_at_max_space_in_pool = 1` keeps the background pool off, so the `OPTIMIZE` does the merge.
CREATE TABLE t_rows_ttl (k UInt64, d DateTime, s String, m String, v UInt64)
ENGINE = MergeTree ORDER BY k TTL d
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    ratio_of_defaults_for_sparse_serialization = 1.0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_optimize_ttl_delete = 1;
INSERT INTO t_rows_ttl SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000);
INSERT INTO t_rows_ttl SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000, 1000);
ALTER TABLE t_rows_ttl ADD COLUMN a UInt64;
ALTER TABLE t_rows_ttl MODIFY COLUMN m String MATERIALIZED if(a = 0, 'fresh', 'old');
CREATE TABLE t_rows_ttl_h AS t_rows_ttl;
ALTER TABLE t_rows_ttl_h MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_rows_ttl_h ATTACH PARTITION tuple() FROM t_rows_ttl;
OPTIMIZE TABLE t_rows_ttl FINAL;
OPTIMIZE TABLE t_rows_ttl_h FINAL;
SELECT '(i)', count(), groupUniqArray(m), sum(v) FROM t_rows_ttl;
SELECT '(i) differing rows', count() FROM
(
    (SELECT k, m FROM t_rows_ttl EXCEPT SELECT k, m FROM t_rows_ttl_h)
    UNION ALL
    (SELECT k, m FROM t_rows_ttl_h EXCEPT SELECT k, m FROM t_rows_ttl)
);

-- (ii) The same with a rows `TTL ... DELETE WHERE` as the only TTL. The `WHERE` also matches rows that are not due:
-- a part where all matching rows are due is dropped right after `INSERT` by a merge that ignores the size limit.
CREATE TABLE t_where_ttl (k UInt64, d DateTime, s String, m String, v UInt64)
ENGINE = MergeTree ORDER BY k TTL d DELETE WHERE v % 4 IN (0, 1)
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    ratio_of_defaults_for_sparse_serialization = 1.0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_optimize_ttl_delete = 1;
INSERT INTO t_where_ttl SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000);
INSERT INTO t_where_ttl SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000, 1000);
ALTER TABLE t_where_ttl ADD COLUMN a UInt64;
ALTER TABLE t_where_ttl MODIFY COLUMN m String MATERIALIZED if(a = 0, 'fresh', 'old');
CREATE TABLE t_where_ttl_h AS t_where_ttl;
ALTER TABLE t_where_ttl_h MODIFY SETTING enable_vertical_merge_algorithm = 0;
ALTER TABLE t_where_ttl_h ATTACH PARTITION tuple() FROM t_where_ttl;
OPTIMIZE TABLE t_where_ttl FINAL;
OPTIMIZE TABLE t_where_ttl_h FINAL;
SELECT '(ii)', count(), groupUniqArray(m), sum(v) FROM t_where_ttl;
SELECT '(ii) differing rows', count() FROM
(
    (SELECT k, m FROM t_where_ttl EXCEPT SELECT k, m FROM t_where_ttl_h)
    UNION ALL
    (SELECT k, m FROM t_where_ttl_h EXCEPT SELECT k, m FROM t_where_ttl)
);

-- (iii) A column that no part stores, but no `MATERIALIZED` column reads it: the merge stays vertical.
CREATE TABLE t_control (k UInt64, d DateTime, s String, m String, v UInt64)
ENGINE = MergeTree ORDER BY k TTL d
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    ratio_of_defaults_for_sparse_serialization = 1.0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_optimize_ttl_delete = 1;
INSERT INTO t_control SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000);
INSERT INTO t_control SELECT number, if(number % 2, '2000-01-01', '2100-01-01'), toString(number), 'old', number FROM numbers(1000, 1000);
ALTER TABLE t_control ADD COLUMN a UInt64;
ALTER TABLE t_control MODIFY COLUMN m String MATERIALIZED if(s = '', 'fresh', 'old');
OPTIMIZE TABLE t_control FINAL;
SELECT '(iii)', count(), groupUniqArray(m), sum(v) FROM t_control;

SYSTEM FLUSH LOGS part_log;
SELECT table, rows, merge_algorithm FROM merged_parts ORDER BY table;

DROP VIEW merged_parts;
DROP TABLE t_rows_ttl;
DROP TABLE t_rows_ttl_h;
DROP TABLE t_where_ttl;
DROP TABLE t_where_ttl_h;
DROP TABLE t_control;
