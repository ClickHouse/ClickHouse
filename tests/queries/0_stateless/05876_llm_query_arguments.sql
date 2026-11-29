SELECT llmQuery(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT llmQuery('chat'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT llmQuery('chat', 'question', map(), 'extra'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT llmQuery(1, 'question'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT llmQuery('chat', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT (llmQuery('chat', 'question', map('max_tokens', '0'))).error_code;
SELECT (llmQuery('chat', 'question', map('max_tokens', '1x'))).error_code;
SELECT (llmQuery('chat', 'question', map('temperature', 'nan'))).error_code;
SELECT (llmQuery('chat', 'question', map('credentials', 'other'))).error_code;
SELECT (llmQuery('chat', 'question', map('max_tokens', '1', 'max_tokens', '2'))).error_code;

SELECT (llmQuery('chat', 'question')).error_code SETTINGS allow_ai_functions = 0;
