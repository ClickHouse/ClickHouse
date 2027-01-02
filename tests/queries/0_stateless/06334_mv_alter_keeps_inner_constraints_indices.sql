-- https://github.com/ClickHouse/ClickHouse/issues/143404
-- Altering a materialized view keeps the constraints, indices and projections of its inner table in the stored definition.

DROP TABLE IF EXISTS mv_143404;
DROP TABLE IF EXISTS src_143404;

CREATE TABLE src_143404 (x Int32) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_143404
    (x Int32, CONSTRAINT c CHECK x > 0, INDEX i x TYPE minmax, PROJECTION p (SELECT x ORDER BY x))
    ENGINE = MergeTree ORDER BY x AS SELECT x FROM src_143404;

ALTER TABLE mv_143404 MODIFY COMMENT 'updated comment';

SELECT position(create_table_query, 'CONSTRAINT c') > 0, position(create_table_query, 'INDEX i') > 0,
    position(create_table_query, 'PROJECTION p') > 0, position(create_table_query, 'updated comment') > 0
FROM system.tables WHERE database = currentDatabase() AND name = 'mv_143404';

DROP TABLE mv_143404;
DROP TABLE src_143404;
