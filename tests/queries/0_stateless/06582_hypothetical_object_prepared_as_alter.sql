-- A hypothetical object stores the declaration that `ALTER TABLE ... ADD` stores: with canonical function names and without the legacy `toTime`

SET use_legacy_to_time = 1;
SET enable_parallel_replicas = 0;

CREATE TABLE t (k UInt64, s String, ts DateTime) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100;
CREATE TABLE r AS t;
INSERT INTO t SELECT number, toString(number), number * 1000 FROM numbers(1000);

CREATE HYPOTHETICAL INDEX i_time ON t (toTime(ts)) TYPE minmax;
CREATE HYPOTHETICAL INDEX i_name ON t (LOWER(s)) TYPE bloom_filter;
CREATE HYPOTHETICAL PROJECTION p ON t (SELECT toTime(ts), LOWER(s) ORDER BY toTime(ts));

ALTER TABLE r ADD INDEX i_time (toTime(ts)) TYPE minmax;
ALTER TABLE r ADD INDEX i_name (LOWER(s)) TYPE bloom_filter;
ALTER TABLE r ADD PROJECTION p (SELECT toTime(ts), LOWER(s) ORDER BY toTime(ts));

SELECT h.name, h.expression, position(r.create_table_query, h.name || ' (' || h.expression || ') TYPE') > 0 AS in_show_create
FROM system.hypothetical_indexes AS h, system.tables AS r
WHERE h.database = currentDatabase() AND r.database = currentDatabase() AND r.name = 'r'
ORDER BY h.name;

SELECT h.name, h.definition, position(r.create_table_query, h.definition) > 0 AS in_show_create
FROM system.hypothetical_projections AS h, system.tables AS r
WHERE h.database = currentDatabase() AND r.database = currentDatabase() AND r.name = 'r';

-- a name that is not canonical made the index useless for the query
DROP HYPOTHETICAL INDEX i_time ON t;
DROP HYPOTHETICAL PROJECTION p ON t;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t WHERE lower(s) = '123') WHERE match(explain, '^ +status:');

DROP TABLE t, r;
