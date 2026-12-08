-- `SYSTEM DROP SCHEMA CACHE FOR SFTP` clears only the schema cache of the `sftp` table function and the `SFTP` engine.
SELECT formatQuery('SYSTEM DROP SCHEMA CACHE FOR SFTP');
SELECT formatQuery('SYSTEM CLEAR SCHEMA CACHE FOR SFTP');
SYSTEM DROP SCHEMA CACHE FOR SFTP;
