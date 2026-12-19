-- Types of `Dynamic` values read by name are cached per thread: a later query must still check its own settings
-- and record the types it uses.

SET input_format_native_decode_types_in_binary_format = 0;
SET param_aggregate_state = '010101640744796e616d6963010000000000000001013c41676772656761746546756e6374696f6e2874696d655365726965734c61737454776f53616d706c65732c2055496e7436342c20466c6f617436342900000000000000000001000000';
SET param_array = '010101640744796e616d6963010000000000000001010d417272617928496e7431323829000000000000000000010000000000000007000000000000000000000000000000';

SELECT dynamicType(d) FROM format(Native, 'd Dynamic', unhex({aggregate_state:String})) SETTINGS enable_time_series_aggregate_functions = 1;
SELECT dynamicType(d) FROM format(Native, 'd Dynamic', unhex({aggregate_state:String})) SETTINGS enable_time_series_aggregate_functions = 0; -- { serverError UNKNOWN_AGGREGATE_FUNCTION }

SELECT dynamicType(d) FROM format(Native, 'd Dynamic', unhex({array:String})) SETTINGS log_queries = 1, log_comment = '06254_warmup';
SELECT dynamicType(d) FROM format(Native, 'd Dynamic', unhex({array:String})) SETTINGS log_queries = 1, log_comment = '06254_check';
SYSTEM FLUSH LOGS query_log;
SELECT has(used_data_type_families, 'Array(Int128)') FROM system.query_log
WHERE type = 'QueryFinish' AND log_comment = '06254_check' AND current_database = currentDatabase() AND event_date >= yesterday();
