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
-- The characters that end the authority or separate the failover options of a URL where it is shown must be percent-encoded,
-- so that the password is hidden.
SELECT * FROM sftp('sftp://user:se?cret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user:se#cret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user:se|cret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM url('sftp://user:se?cret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE sftp_table (x UInt8) ENGINE = SFTP('sftp://user:se?cret@127.0.0.1:1/file.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user:se%3F%23%7Ccret@127.0.0.1:1/file.csv', 'CSV', 'x UInt8'); -- { serverError NETWORK_ERROR }

-- The files of a path with wildcards are found by the names in the listings of directories, where `.`, `..` and an empty name
-- are not: starting with the component of the first wildcard they would silently match nothing, also as one of the alternatives
-- in braces. Before that component they are sent to the server as they are.
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/*/./file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/{a,b}//../file*.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM url('sftp://user@127.0.0.1:1/directory/file?.csv/..', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/{.,subdirectory}/file*.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/{subdirectory,..}/{a,b}.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/*/{a,b/.}/file{1..3}.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/*/{a/,b}/file.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/*/', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/../.hidden/./*/..data/{.a,b.}{.,c}file.csv', 'CSV', 'x UInt8', password = 'secret'); -- { serverError NETWORK_ERROR }
-- A path whose only wildcard is one group of alternatives is not compared with listings: every alternative is read as a path.
SELECT * FROM sftp('sftp://user@127.0.0.1:1/directory/{.,subdirectory}/file.csv', 'CSV', 'x UInt8', password = 'secret'); -- { serverError NETWORK_ERROR }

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
