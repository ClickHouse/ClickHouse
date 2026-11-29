-- Reject overflow before converting seconds to `Poco::Timespan` microseconds or dispatching HTTP.
CREATE NAMED COLLECTION timeout_bounds_05879 AS provider='openai', endpoint='http://localhost:1/v1/chat/completions', api_key='unused', model='test-model';
SELECT aiGenerate('question', map('credentials','timeout_bounds_05879')) SETTINGS ai_function_request_timeout_sec=9223372036855, ai_function_max_retries=0; -- { serverError BAD_ARGUMENTS }
SELECT aiGenerate('question', map('credentials','timeout_bounds_05879')) SETTINGS ai_function_request_timeout_sec=18446744073709551615, ai_function_max_retries=0; -- { serverError BAD_ARGUMENTS }
DROP NAMED COLLECTION timeout_bounds_05879;
