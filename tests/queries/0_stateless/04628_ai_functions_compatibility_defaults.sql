-- =============================================================================
-- AI function default flips: `ai_function_max_api_calls_per_query` from 0 (unlimited) to 1000 in 26.8, then
-- `ai_function_max_api_calls_per_query` back to 0 (unlimited), `ai_function_max_retries` from 0 to 3 and
-- the new `ai_function_max_concurrent_requests_per_thread` at 8 where requests used to go out one at a
-- time (1), all three backported to 26.8.
-- `compatibility = 26.6` predates all of them and `compatibility = 26.9` reverts none of them,
-- which pins the previous_value/new_value pairs in the history records of these settings.
-- =============================================================================

SELECT '-- Current defaults';
SELECT getSetting('ai_function_max_api_calls_per_query'), getSetting('ai_function_max_retries'), getSetting('ai_function_max_concurrent_requests_per_thread');

SELECT '-- compatibility = 26.9 keeps the current defaults, which 26.8 already has';
SET compatibility = '26.9';
SELECT getSetting('ai_function_max_api_calls_per_query'), getSetting('ai_function_max_retries'), getSetting('ai_function_max_concurrent_requests_per_thread');

SELECT '-- compatibility = 26.6 restores the legacy defaults';
SET compatibility = '26.6';
SELECT getSetting('ai_function_max_api_calls_per_query'), getSetting('ai_function_max_retries'), getSetting('ai_function_max_concurrent_requests_per_thread');

-- =============================================================================
-- Cleanup
-- =============================================================================

SET compatibility = '';
