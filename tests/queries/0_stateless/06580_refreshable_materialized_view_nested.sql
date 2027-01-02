-- Tags: atomic-database

-- A refresh creates the target again: its `Nested` column must stay whole, and the setting must still apply to the query (`m.x`).
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY
    AS SELECT CAST([tuple(1)], 'Nested(x UInt64)') AS n, m.x AS y FROM format(JSONEachRow, 'm Nested(x UInt64)', '{"m.x": [2]}');
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT n, toTypeName(n), y FROM mv;

-- A `TO` table keeps its definition too, also when the query does not return the `Nested` column.
CREATE TABLE target (k UInt64, n Nested(x UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS flatten_nested = 0;
CREATE MATERIALIZED VIEW mv_to REFRESH EVERY 1 YEAR TO target EMPTY AS SELECT 1::UInt64 AS k;
SYSTEM REFRESH VIEW mv_to;
SYSTEM WAIT VIEW mv_to;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'target' ORDER BY position;

DROP TABLE mv_to;
DROP TABLE target;
DROP TABLE mv;
