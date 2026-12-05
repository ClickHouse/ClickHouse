SELECT tupleNames(llmQuery('unknown-model','question')) = ['query_id', 'request_id', 'start_time', 'end_time', 'duration_microseconds', 'model', 'upstream_model', 'deployment', 'input_tokens', 'output_tokens', 'cache_read_tokens', 'cache_write_tokens', 'status', 'error_code', 'http_status', 'error_message', 'response'];
SELECT toTypeName((llmQuery('unknown-model','question')).request_id);
SELECT (llmQuery('unknown-model','question')).status;
SELECT (llmQuery('unknown-model','question')).error_code > 0;
SELECT isNull(llmQuery('unknown-model',NULL::Nullable(String)));
