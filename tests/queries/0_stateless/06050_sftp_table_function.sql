-- Tags: no-fasttest
-- Tag no-fasttest: the fast test build has no libssh.

-- There is no SFTP server in the tests, so only the arguments, the errors and the masking of the password are checked.
-- The storage opens no connection at creation time when the structure is given.

SELECT name FROM system.table_functions WHERE name = 'sftp';
SELECT name FROM system.table_engines WHERE name = 'SFTP';

SELECT * FROM sftp('sftp://localhost/data.csv', 'user'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM sftp('sftp://localhost/data.csv', 'user', 'password', 'CSV', 'a String', 'none', 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM sftp('http://localhost/data.csv', 'user', 'password', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://localhost', 'user', 'password', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://localhost:0/data.csv', 'user', 'password', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://localhost:65536/data.csv', 'user', 'password', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://alice@localhost/data.csv', 'bob', 'password', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }

-- Nothing listens on port 1.
SELECT * FROM sftp('sftp://127.0.0.1:1/data.csv', 'user', 'secret_value_do_not_log', 'CSV', 'a String'); -- { serverError SSH_EXCEPTION }
SELECT * FROM sftp('sftp://user@[::1]:1/data.csv', '', 'secret_value_do_not_log', 'CSV', 'a String'); -- { serverError SSH_EXCEPTION }

INSERT INTO FUNCTION sftp('sftp://127.0.0.1:1/data.csv', 'user', 'secret_value_do_not_log', 'CSV', 'a String') VALUES ('a'); -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS sftp_secret;
CREATE TABLE sftp_secret (a String) ENGINE = SFTP('sftp://127.0.0.1:1/data/*.csv', 'user', 'secret_value_do_not_log', 'CSV');
SHOW CREATE TABLE sftp_secret FORMAT TSVRaw;
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'sftp_secret';
SELECT * FROM sftp_secret; -- { serverError SSH_EXCEPTION }
DROP TABLE sftp_secret;

SYSTEM FLUSH LOGS query_log;
SELECT count() > 0, countIf(query LIKE '%secret_value_do_not_log%') FROM system.query_log
WHERE current_database = currentDatabase()
  AND query LIKE '%sftp%'
  AND query NOT LIKE '%system.query_log%'
  AND event_date >= yesterday() AND event_time > now() - INTERVAL 5 MINUTE;
