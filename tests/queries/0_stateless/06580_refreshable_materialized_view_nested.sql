-- Tags: atomic-database

-- A refresh creates the target again: its `Nested` column must stay whole, and the setting must still apply to the query (`m.x`).
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT CAST([tuple(1)], 'Nested(x UInt64)') AS n, m.x AS y FROM format(JSONEachRow, 'm Nested(x UInt64)', '{"m.x": [2]}');
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT n, toTypeName(n), y FROM mv;
DROP TABLE mv;
