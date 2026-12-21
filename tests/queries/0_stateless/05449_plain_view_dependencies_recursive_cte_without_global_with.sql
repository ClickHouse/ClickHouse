-- Regression test: the analyzer puts the working table of a recursive common table expression into the scopes of its
-- recursive members, so a bare name there is that table whatever `enable_global_with_statement` is, both in a live query
-- and in the copies of the body a view stores. Such a name is not a dependency: a table of the same name can be dropped
-- while `check_referential_table_dependencies` is enabled, and the views keep returning the same rows without it.

SET enable_analyzer = 1;

CREATE TABLE r (n UInt64) ENGINE = Memory;
INSERT INTO r VALUES (2);

CREATE VIEW v_setting AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
    SELECT * FROM r SETTINGS enable_global_with_statement = 0;

CREATE VIEW v_enclosing_setting AS
    SELECT * FROM (WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r)
    SETTINGS enable_global_with_statement = 0;

-- A trailing `SETTINGS` clause of the body applies to every member.
CREATE VIEW v_body_setting AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3 SETTINGS enable_global_with_statement = 0)
    SELECT * FROM r;

-- A subquery of the recursive member which disables the setting.
CREATE VIEW v_member_subquery AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM (SELECT n FROM r SETTINGS enable_global_with_statement = 0) WHERE n < 3)
    SELECT * FROM r;

-- The copy of the body is in a subquery, which does not see the common table expression with the setting disabled.
CREATE VIEW v_nested AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
    SELECT * FROM (SELECT * FROM r);

CREATE VIEW v_session AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
    SELECT * FROM r;

SET enable_global_with_statement = 0;
CREATE VIEW v_created_without_global_with AS
    WITH RECURSIVE r AS (SELECT toUInt64(1) AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
    SELECT * FROM r;
SET enable_global_with_statement = 1;

SELECT name, dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 'r';
DROP TABLE r SETTINGS check_referential_table_dependencies = 1;

SELECT 'v_setting', * FROM v_setting ORDER BY n;
SELECT 'v_enclosing_setting', * FROM v_enclosing_setting ORDER BY n;
SELECT 'v_body_setting', * FROM v_body_setting ORDER BY n;
SELECT 'v_member_subquery', * FROM v_member_subquery ORDER BY n;
SELECT 'v_nested', * FROM v_nested ORDER BY n;
SELECT 'v_nested, disabled', * FROM v_nested ORDER BY n SETTINGS enable_global_with_statement = 0;
SELECT 'v_session', * FROM v_session ORDER BY n;
SELECT 'v_session, disabled', * FROM v_session ORDER BY n SETTINGS enable_global_with_statement = 0;
SELECT 'v_created_without_global_with', * FROM v_created_without_global_with ORDER BY n;
