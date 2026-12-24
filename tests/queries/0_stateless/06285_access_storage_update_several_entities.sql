-- Tags: no-parallel
-- Tag no-parallel: the test creates server-global access entities (CREATE USER, CREATE ROLE, CREATE QUOTA).

-- ALTER QUOTA with several names and SET DEFAULT ROLE with several users update several access
-- entities in one statement. The access storage splits the named entities into writeable and
-- read-only ones, updates the writeable ones first and attempts the read-only ones afterwards, so a
-- read-only entity in the list fails after the writeable ones already carry the new limit.
--
-- Behaviour source:
--   docs/reference/statements/alter/quota.mdx - ALTER QUOTA [IF EXISTS] name ... FOR INTERVAL ... MAX
--   docs/reference/statements/set-role.mdx - "You can set as default only the previously granted
--     roles. If the role isn't granted to a user, ClickHouse throws an exception."
--   docs/concepts/features/security/access-rights.mdx - access entities come either from the SQL
--     driven workflow or from the server configuration file users.xml; the users_xml storage is not
--     SQL managed, so a quota defined there cannot be altered by a statement.

DROP QUOTA IF EXISTS q1_06285, q2_06285;
DROP USER IF EXISTS u1_06285, u2_06285;
DROP ROLE IF EXISTS r_06285;

SELECT '-- IF EXISTS with no matching quota: the statement succeeds and creates nothing';
ALTER QUOTA IF EXISTS qx_06285, qy_06285 FOR INTERVAL 1 DAY MAX queries = 7;
SELECT count() FROM system.quotas WHERE name IN ('qx_06285', 'qy_06285');

SELECT '-- the role is granted to neither user: the statement fails and no user is changed';
CREATE USER u1_06285, u2_06285;
CREATE ROLE r_06285;
SET DEFAULT ROLE r_06285 TO u1_06285, u2_06285; -- { serverError SET_NON_GRANTED_ROLE }
SELECT count() FROM system.users WHERE name IN ('u1_06285', 'u2_06285')
    AND default_roles_all AND default_roles_list = [] AND default_roles_except = [];

SELECT '-- a quota of the read-only users_xml storage in the list';
SELECT storage FROM system.quotas WHERE name = 'default';
CREATE QUOTA q1_06285, q2_06285;
ALTER QUOTA q1_06285, q2_06285, default FOR INTERVAL 1 DAY MAX queries = 7; -- { serverError ACCESS_STORAGE_READONLY }
SELECT count() FROM system.quota_limits WHERE quota_name IN ('q1_06285', 'q2_06285')
    AND duration = 86400 AND max_queries = 7;
SELECT count() FROM system.quota_limits WHERE quota_name = 'default' AND max_queries = 7;

DROP QUOTA q1_06285, q2_06285;
DROP USER u1_06285, u2_06285;
DROP ROLE r_06285;
