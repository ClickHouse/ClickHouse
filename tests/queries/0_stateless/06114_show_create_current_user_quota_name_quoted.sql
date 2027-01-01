-- A user named `current_user` or a quota named `current` stays quoted, or it would parse back as the current user or quota.
SELECT formatQuery(formatQuery('SHOW CREATE USER `current_user`'));
SELECT formatQuery(formatQuery('SHOW CREATE USER `currentUser`'));
SELECT formatQuery(formatQuery('SHOW CREATE USER `CURRENT_USER`, u2'));
SELECT formatQuery(formatQuery('SHOW CREATE QUOTA `current`'));
SELECT formatQuery(formatQuery('SHOW CREATE QUOTAS `CURRENT`, q2'));
-- The bare keywords still mean the current user and quota, and other entity types are not affected.
SELECT formatQuery('SHOW CREATE USER CURRENT_USER');
SELECT formatQuery('SHOW CREATE QUOTA CURRENT');
SELECT formatQuery('SHOW CREATE ROLE `current`');
