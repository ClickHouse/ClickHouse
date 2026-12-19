-- `SQL SECURITY DEFINER` / `NONE` views that hide rows are sealed since 26.10, so a `compatibility` before 26.10
-- selects `sql_security_view_isolation = 'transparent'`, and 26.10 or later keeps the default `opaque`.
-- A value set explicitly is not affected by `compatibility`.

SELECT 'default';
SELECT value, changed FROM system.settings WHERE name = 'sql_security_view_isolation';

SELECT 'before 26.10';
SET compatibility = '26.9';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET compatibility = '26.8';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET compatibility = '24.3';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';

SELECT '26.10 and later';
SET compatibility = '26.10';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET compatibility = '26.11';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET compatibility = '26.12';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';

SELECT 'back to no compatibility';
SET compatibility = '26.8';
SET compatibility = '';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';

SELECT 'an explicit value wins';
SET sql_security_view_isolation = 'key_lookup';
SET compatibility = '26.8';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET sql_security_view_isolation = 'opaque';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';
SET compatibility = '';
SET sql_security_view_isolation = 'transparent';
SET compatibility = '26.12';
SELECT value FROM system.settings WHERE name = 'sql_security_view_isolation';

SELECT 'the history';
SELECT version, tupleElement(c, 'previous_value'), tupleElement(c, 'new_value')
FROM system.settings_changes ARRAY JOIN changes AS c
WHERE type = 'Session' AND tupleElement(c, 'name') = 'sql_security_view_isolation'
ORDER BY toUInt32(splitByChar('.', version)[2]);
