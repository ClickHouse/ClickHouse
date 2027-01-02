-- A refreshable materialized view cannot depend on a temporary table of the session: the refresh task
-- would resolve the bare name against the database of the view.
-- `APPEND` is used because a non-`APPEND` refresh into a non-replicated table is refused in a `Replicated` database.

DROP TABLE IF EXISTS secret;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS mv;

CREATE TABLE secret (x UInt8) ENGINE = Memory;
CREATE TABLE dst (x UInt8) ENGINE = Memory;
CREATE TEMPORARY TABLE secret (x UInt8) ENGINE = Memory;

CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON secret APPEND TO dst AS SELECT toUInt8(1) AS x; -- { serverError BAD_ARGUMENTS }

CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR APPEND TO dst AS SELECT toUInt8(1) AS x;
ALTER TABLE mv MODIFY REFRESH EVERY 2 YEAR DEPENDS ON secret APPEND; -- { serverError BAD_ARGUMENTS }

-- Once the temporary table is dropped, the name is the table of the current database.
DROP TEMPORARY TABLE secret;
ALTER TABLE mv MODIFY REFRESH EVERY 2 YEAR DEPENDS ON secret APPEND;
SELECT replaceAll(create_table_query, currentDatabase(), 'db') LIKE '%DEPENDS ON db.secret%' FROM system.tables WHERE database = currentDatabase() AND name = 'mv';

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE secret;
