-- Tags: no-fasttest
-- no-fasttest: SFTP requires libssh, which is not in the fast test build.

-- What is checked about the `sftp` table function and the `SFTP` table engine without an SFTP server.

-- The URL.
SELECT * FROM sftp('sftp://127.0.0.1'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('http://127.0.0.1/file.csv'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp:///file.csv'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://127.0.0.1:99999/file.csv'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://127.0.0.1:port/file.csv'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.{1,2}/file.csv'); -- { serverError BAD_ARGUMENTS }

-- The files of a path with wildcards are found by the names in the listings of directories, where `.` and `..` are not:
-- after a wildcard they would silently match nothing. Before the first wildcard they are sent to the server as they are.
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/*/./file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/{a,b}//../file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM url('sftp://user@127.0.0.1:1/directory/file?.csv/..', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/../.hidden/./*/..data/.file.csv', 'CSV', 'x UInt8', password = 'secret'); -- { serverError NETWORK_ERROR }

-- The arguments.
SELECT * FROM sftp(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM sftp('sftp://user@127.0.0.1/file.csv', 'CSV', 'x UInt8', 'gzip', 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT * FROM sftp('sftp://user@127.0.0.1/file.csv', 'CSV', 'x UInt8', pasword = 'secret'); -- { serverError BAD_ARGUMENTS }

-- A server does not take the user name from its own OS account.
SELECT * FROM sftp('sftp://127.0.0.1/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }

-- Nothing listens on this port. The `url` table function reads `sftp://` URLs with the `sftp` table function.
SELECT * FROM sftp('sftp://user@127.0.0.1:1/file.csv', 'CSV', 'x UInt8', password = 'secret'); -- { serverError NETWORK_ERROR }
SELECT * FROM url('sftp://user:secret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError NETWORK_ERROR }

-- Files on an SFTP server can be read, but not written.
INSERT INTO FUNCTION sftp('sftp://user@127.0.0.1:1/file.csv', 'CSV', 'x UInt8', password = 'secret') VALUES (1); -- { serverError NOT_IMPLEMENTED }

-- A table with a specified structure is created without connecting to the server, and the secrets in its definition are hidden.
DROP TABLE IF EXISTS sftp_table;
CREATE TABLE sftp_table (x UInt8) ENGINE = SFTP('sftp://user@127.0.0.1/file.csv', 'CSV', 'gzip', 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE sftp_table (x UInt8) ENGINE = SFTP('sftp://user@127.0.0.1/file.csv', 'CSV', unknown = 1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE sftp_table (x UInt8) ENGINE = SFTP('sftp://user:secret1@127.0.0.1:1/directory/file.csv', 'CSV', password = 'secret2', private_key = 'secret3', private_key_passphrase = 'secret4', host_key = 'SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA');
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'sftp_table';
SELECT * FROM sftp_table; -- { serverError NETWORK_ERROR }
INSERT INTO sftp_table VALUES (1); -- { serverError NOT_IMPLEMENTED }
DROP TABLE sftp_table;
