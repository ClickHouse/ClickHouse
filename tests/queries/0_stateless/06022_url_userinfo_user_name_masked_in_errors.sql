-- Tags: no-fasttest
-- The user name of a URL can be a token. A remote server that rejects it echoes it on its own, like
-- `<user>: Authentication failed`, and the error shown to the user must hide it as the logged URL does.

SELECT * FROM url('http://SECRET_06022_TOKEN:wrong_password_06022@127.0.0.1:8123/?query=SELECT+1', 'TSV', 'x UInt8') SETTINGS http_max_tries = 1; -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

-- The same through a user name that is the whole userinfo.
SELECT * FROM url('http://SECRET_06022_ALONE@127.0.0.1:8123/?query=SELECT+1', 'TSV', 'x UInt8') SETTINGS http_max_tries = 1; -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

SYSTEM FLUSH LOGS query_log;

SELECT 'query_log', count() FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionWhileProcessing' AND exception LIKE '%Authentication failed%';

SELECT 'query_log_leaks', count() FROM system.query_log
WHERE current_database = currentDatabase() AND exception LIKE '%SECRET\_06022\_%';

-- The remote side is this server: its own authentication errors name the user it was sent, which is not a leak.
SELECT 'errors', count() FROM system.errors WHERE last_error_message LIKE '%SECRET\_06022\_%' AND name NOT IN ('AUTHENTICATION_FAILED', 'UNKNOWN_USER');
