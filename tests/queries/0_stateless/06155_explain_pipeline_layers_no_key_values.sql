-- EXPLAIN PIPELINE of a read split into primary key layers prints no stored key value: a user allowed to
-- read only a non-key column can run it.
SET force_primary_key_reverse_order = 0;

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};

DROP TABLE IF EXISTS t_asc;
DROP TABLE IF EXISTS t_desc;
CREATE TABLE t_asc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret SETTINGS index_granularity = 64;
CREATE TABLE t_desc (secret String, public UInt32) ENGINE = ReplacingMergeTree ORDER BY secret DESC SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_asc;
SYSTEM STOP MERGES t_desc;

-- Three overlapping parts in each table.
INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
INSERT INTO t_asc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);
INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000);
INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(1000, 2000);
INSERT INTO t_desc SELECT concat('SECRETVALUE_', toString(number)), number % 10 FROM numbers(2000, 2000);

GRANT SELECT(public) ON t_asc TO {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT(public) ON t_desc TO {CLICKHOUSE_DATABASE:Identifier};
-- `SELECT ... FROM (EXPLAIN ...)` reads the table function `viewExplain`, which needs this grant.
GRANT CREATE TEMPORARY TABLE ON *.* TO {CLICKHOUSE_DATABASE:Identifier};

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT secret FROM t_asc LIMIT 1; -- { serverError ACCESS_DENIED }

-- The first column checks that the read is split into layers, the second counts lines with a key value.
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE SELECT public FROM t_asc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE header = 1 SELECT public FROM t_asc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE graph = 1 SELECT public FROM t_asc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE SELECT public FROM t_desc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE header = 1 SELECT public FROM t_desc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT countIf(explain LIKE '%FilterSortedStreamByRange%') > 0, countIf(explain LIKE '%SECRETVALUE%')
FROM (EXPLAIN PIPELINE graph = 1 SELECT public FROM t_desc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0);

-- FINAL still returns every key once.
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count(), sum(public) FROM t_asc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count(), sum(public) FROM t_desc FINAL SETTINGS max_threads = 4, max_final_threads = 4, enable_vertical_final = 0;

DROP TABLE t_asc;
DROP TABLE t_desc;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
