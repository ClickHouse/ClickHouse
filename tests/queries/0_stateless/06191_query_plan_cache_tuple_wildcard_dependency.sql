-- A compound matcher (`t.*`, `t.COLUMNS(...)`) expands the elements of a `Tuple` column at planning
-- time, so a cached plan must be invalidated when the layout of the tuple changes.

SET enable_query_plan_cache = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS qpc_tuple;
CREATE TABLE qpc_tuple (t Tuple(a UInt8, b UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO qpc_tuple VALUES ((1, 2));
SELECT t.* FROM qpc_tuple;
SELECT t.COLUMNS('^[a-z]$') FROM qpc_tuple;

DROP TABLE qpc_tuple;
CREATE TABLE qpc_tuple (t Tuple(a UInt8, b UInt8, c UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO qpc_tuple VALUES ((1, 2, 3));
SELECT t.* FROM qpc_tuple;
SELECT t.COLUMNS('^[a-z]$') FROM qpc_tuple;
SELECT t.* FROM qpc_tuple SETTINGS enable_query_plan_cache = 0;

DROP TABLE qpc_tuple;
