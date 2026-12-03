-- Tags: no-fasttest
-- Credentials in a URL are hidden the same way in error messages, system tables and SHOW CREATE:
-- the userinfo, the signed parameters of known providers and the parameters with common credential names.

DROP DICTIONARY IF EXISTS dict_token;
DROP DICTIONARY IF EXISTS dict_userinfo;

-- A parse error appends `(in file/uri ...)` with the URL.
SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+%27not_a_number%27&param_token=SECRET_06016_A&param_page=2', 'TSV', 'a UInt64'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

-- An HTTP error prints the URL in `Received error from remote server`.
SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT+1&access_token=SECRET_06016_B&page=2', 'TSV', 'a UInt64'); -- { serverError RECEIVED_ERROR_FROM_REMOTE_IO_SERVER }

-- A rejected setting value is quoted in the error.
SET format_avro_schema_registry_url = 'http://[?X-Amz-Signature=SECRET_06016_F'; -- { serverError BAD_ARGUMENTS }

-- The schema inference cache keeps the URL.
DESCRIBE url('http://127.0.0.1:8123/?query=SELECT+1&param_api_key=SECRET_06016_C&param_page=2', 'TSV') FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT 'query_log', extract(exception, 'in file/uri [^)]*|remote server [^ ]*|X-Amz-Signature=[A-Za-z0-9_\\[\\]]*')
FROM system.query_log
WHERE current_database = currentDatabase() AND exception != ''
ORDER BY event_time_microseconds;

SELECT 'errors', count() FROM system.errors WHERE last_error_message LIKE '%SECRET\_06016\_%';

SELECT 'schema_inference_cache', source FROM system.schema_inference_cache WHERE source LIKE '%&param\_api\_key=%&param\_page=2';

-- A dictionary keeps the last load error in `system.dictionaries.last_exception`.
CREATE DICTIONARY dict_token (key UInt64, value String) PRIMARY KEY key
SOURCE(HTTP(URL 'http://127.0.0.1:8123/?query=SELECT+%27x%27,%27y%27&param_token=SECRET_06016_D&param_page=2' FORMAT 'TSV'))
LIFETIME(0) LAYOUT(FLAT());

CREATE DICTIONARY dict_userinfo (key UInt64, value String) PRIMARY KEY key
SOURCE(HTTP(URL 'http://default:SECRET_06016_E@127.0.0.1:8123/?query=SELECT+1' FORMAT 'TSV'))
LIFETIME(0) LAYOUT(FLAT());

SYSTEM RELOAD DICTIONARY dict_token; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

SELECT 'last_exception', name, extract(last_exception, 'in file/uri [^)]*|remote server [^ ]*')
FROM system.dictionaries WHERE database = currentDatabase() AND name = 'dict_token';

SELECT 'show_create', extract(create_table_query, 'URL \'[^\']*\'')
FROM system.tables WHERE database = currentDatabase() ORDER BY name;

DROP DICTIONARY dict_token;
DROP DICTIONARY dict_userinfo;
