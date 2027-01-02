-- Tags: no-parallel, no-replicated-database
-- no-parallel: creates and drops a global named collection
-- no-replicated-database: named collections are server-global, not database-scoped

-- `ai_function_request_timeout_sec` is at most 9223372036854, the largest number of seconds a `Poco::Timespan` can hold.
-- A larger value would overflow into a short, negative or zero timeout. The limit is checked before any request is sent.

DROP NAMED COLLECTION IF EXISTS ai_request_timeout_limit;
CREATE NAMED COLLECTION ai_request_timeout_limit AS
    provider = 'openai', endpoint = 'http://localhost:1/v1/chat/completions', model = 'test-model', api_key = 'fake-key';

SELECT aiGenerate('a', map('credentials', 'ai_request_timeout_limit')) SETTINGS ai_function_request_timeout_sec = 9223372036855; -- { serverError BAD_ARGUMENTS }
SELECT aiGenerate('a', map('credentials', 'ai_request_timeout_limit')) SETTINGS ai_function_request_timeout_sec = 18446744073710; -- { serverError BAD_ARGUMENTS }
SELECT aiGenerate('a', map('credentials', 'ai_request_timeout_limit')) SETTINGS ai_function_request_timeout_sec = 18446744073709551615; -- { serverError BAD_ARGUMENTS }

-- The maximum itself is accepted: the request fails against the unreachable endpoint and the row gets an empty result.
SELECT aiGenerate('a', map('credentials', 'ai_request_timeout_limit'))
SETTINGS ai_function_request_timeout_sec = 9223372036854, ai_function_max_retries = 0, ai_function_throw_on_error = 0;

DROP NAMED COLLECTION ai_request_timeout_limit;
