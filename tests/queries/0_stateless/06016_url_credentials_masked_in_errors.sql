-- Tags: no-fasttest
-- Credentials in a URL are hidden the same way in error messages, system tables and SHOW CREATE:
-- the userinfo, the signed parameters of known providers and the parameters with common credential names.

DROP DICTIONARY IF EXISTS dict_token;
DROP DICTIONARY IF EXISTS dict_userinfo;
DROP TABLE IF EXISTS url_port;
DROP TABLE IF EXISTS url_failover;

-- A parse error appends `(in file/uri ...)` with the URL.
SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+%27not_a_number%27&param_token=SECRET_06016_A&param_page=2', 'TSV', 'a UInt64'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

-- An HTTP error prints the URL in `Received error from remote server`.
SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+1&access_token=SECRET_06016_B&page=2', 'TSV', 'a UInt64'); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

-- A remote error body that echoes a credential of the request has it scrubbed.
SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+throwIf(1,%7Btoken:String%7D)&param_token=SECRET_06016_J', 'TSV', 'a UInt64') SETTINGS http_max_tries = 1; -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

-- An invalid S3 URL is quoted in the error.
SELECT count() FROM s3('http://localhost:11111/bucketname/k.csv?api_key=SECRET_06016_K', 'CSV') SETTINGS s3_uri_style = 'virtual_hosted'; -- { serverError BAD_ARGUMENTS }

-- A rejected setting value is quoted in the error.
SET format_avro_schema_registry_url = 'http://[?X-Amz-Signature=SECRET_06016_F'; -- { serverError BAD_ARGUMENTS }

-- The schema inference cache keeps the URL.
DESCRIBE url('http://127.0.0.1:8123/?query=SELECT+1&param_api_key=SECRET_06016_C&param_page=2', 'TSV') FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT 'query_log', extract(exception, 'in file/uri [^)]*|remote server [^ ]*|X-Amz-Signature=[A-Za-z0-9_\\[\\]]*|style uri: [^ ]*')
FROM system.query_log
WHERE current_database = currentDatabase() AND exception != ''
ORDER BY event_time_microseconds;

SELECT 'query_log_leaks', count() FROM system.query_log WHERE current_database = currentDatabase() AND exception LIKE '%SECRET\_06016\_%';

-- The remote side of J is this server: its `throwIf` error carries the secret it was sent, which is not a leak.
SELECT 'errors', count() FROM system.errors WHERE last_error_message LIKE '%SECRET\_06016\_%' AND name != 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO';

SELECT 'schema_inference_cache', source FROM system.schema_inference_cache WHERE source LIKE '%&param\_api\_key=%&param\_page=2';

-- A dictionary keeps the last load error in `system.dictionaries.last_exception`.
CREATE DICTIONARY dict_token (key UInt64, value String) PRIMARY KEY key
SOURCE(HTTP(URL 'http://127.0.0.1:8123/?query=SELECT+%27x%27,%27y%27&param_token=SECRET_06016_D&param_page=2' FORMAT 'TSV'))
LIFETIME(0) LAYOUT(FLAT());

CREATE DICTIONARY dict_userinfo (key UInt64, value String) PRIMARY KEY key
SOURCE(HTTP(URL 'http://default:SECRET_06016_E@127.0.0.1:8123/?query=SELECT+1' FORMAT 'TSV'))
LIFETIME(0) LAYOUT(FLAT());

-- `url` and `URL` take failover options separated by `|`; each one is masked.
CREATE TABLE url_port (x UInt8) ENGINE = URL('http://localhost:11111?access_token=abc@SECRET_06016_G', 'CSV');
CREATE TABLE url_failover (x UInt8) ENGINE = URL('http://u1@localhost:11111/x|http://u2:SECRET_06016_H@localhost:11112/x', 'CSV');
-- A URL inside a parameter of another URL is masked on its own too.
CREATE TABLE url_nested (x UInt8) ENGINE = URL('https://proxy.invalid/?next=https://u:SECRET_06016_I@host/private', 'CSV');

SYSTEM RELOAD DICTIONARY dict_token; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

SELECT 'last_exception', name, extract(last_exception, 'in file/uri [^)]*|remote server [^ ]*')
FROM system.dictionaries WHERE database = currentDatabase() AND name = 'dict_token';

SELECT 'show_create', name, extract(create_table_query, 'URL\\(? ?\'[^\']*\'')
FROM system.tables WHERE database = currentDatabase() ORDER BY name;

DROP DICTIONARY dict_token;
DROP DICTIONARY dict_userinfo;
DROP TABLE url_port;
DROP TABLE url_failover;
DROP TABLE url_nested;
