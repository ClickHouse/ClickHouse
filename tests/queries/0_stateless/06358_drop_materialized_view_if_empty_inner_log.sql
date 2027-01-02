-- https://github.com/ClickHouse/ClickHouse/issues/143880
-- `DROP TABLE IF EMPTY` must not drop a materialized view whose nonempty inner table does not report the number of rows.

DROP TABLE IF EXISTS mv_06358;
DROP TABLE IF EXISTS source_06358;

CREATE TABLE source_06358 (x UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_06358 ENGINE = TinyLog AS SELECT x FROM source_06358;
INSERT INTO mv_06358 VALUES (42);

DROP TABLE IF EMPTY mv_06358; -- { serverError TABLE_NOT_EMPTY }
DROP VIEW IF EMPTY mv_06358; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM mv_06358;
DROP TABLE mv_06358 SETTINGS ignore_drop_queries_probability = 0;

-- An empty inner table reports zero rows, so the view can be dropped.
CREATE MATERIALIZED VIEW mv_06358 ENGINE = TinyLog AS SELECT x FROM source_06358;
DROP TABLE IF EMPTY mv_06358 SETTINGS ignore_drop_queries_probability = 0;
EXISTS TABLE mv_06358;

DROP TABLE source_06358;
