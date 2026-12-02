-- A full-definition `ATTACH` of a refreshable materialized view refuses an explicit UUID of its target, as `CREATE` does.

CREATE TABLE source (x UInt64) ENGINE = Memory;
CREATE TABLE target (x UInt64) ENGINE = MergeTree ORDER BY x;

ATTACH MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO target UUID 'aaf02434-541c-4c65-99fd-e30d4cda0130' (x UInt64)
EMPTY AS SELECT x FROM source; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO target UUID 'aaf02434-541c-4c65-99fd-e30d4cda0130' (x UInt64)
EMPTY AS SELECT x FROM source; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'mv';

DROP TABLE target;
DROP TABLE source;
