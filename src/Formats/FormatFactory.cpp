#include <Formats/FormatFactory.h>

#include <unistd.h>
#include <Common/DateLUT.h>
#include <Formats/FormatSettings.h>
#include <Formats/FormatEncodingRunner.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <IO/ParallelReadBuffer.h>
#include <IO/SharedThreadPools.h>
#include <IO/WithFileSize.h>
#include <IO/WriteHelpers.h>
#include <IO/BufferWithOwnMemory.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Processors/Formats/Impl/MySQLOutputFormat.h>
#include <Processors/Formats/Impl/ParallelFormattingOutputFormat.h>
#include <Processors/Formats/Impl/ParallelParsingInputFormat.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <Processors/Formats/AggregateFunctionStatesFromValuesInputFormat.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/SipHash.h>
#include <Common/KnownObjectNames.h>
#include <Common/RemoteHostFilter.h>
#include <Common/tryGetFileNameByFileDescriptor.h>
#include <Core/Defines.h>
#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <IO/UTFConvertingReadBuffer.h>
#include <Processors/Formats/ISchemaReader.h>

#include <boost/algorithm/string/case_conv.hpp>
#include <concepts>
#include <set>

namespace DB
{
namespace Setting
{
    /// There are way too many format settings to handle extern declarations manually.
#define DECLARE_FORMAT_EXTERN(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    extern const Settings ## TYPE NAME;
FORMAT_FACTORY_SETTINGS(DECLARE_FORMAT_EXTERN, INITIALIZE_SETTING_EXTERN)
#undef DECLARE_FORMAT_EXTERN

    extern const SettingsBool apply_string_filters_during_scan;
    extern const SettingsBool http_write_exception_in_output_format;
    extern const SettingsBool log_queries;
    extern const SettingsUInt64 max_download_buffer_size;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_memory_usage;
    extern const SettingsUInt64 max_memory_usage_for_user;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsNonZeroUInt64 min_chunk_bytes_for_parallel_parsing;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsInt64 zstd_window_log_max;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsAggregateFunctionInputFormat aggregate_function_input_format;
    extern const SettingsBool allow_special_serialization_kinds_in_output_formats;
    extern const SettingsBool enable_nullable_tuple_type;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT;
    extern const int LOGICAL_ERROR;
    extern const int FORMAT_IS_NOT_SUITABLE_FOR_INPUT;
    extern const int FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT;
    extern const int BAD_ARGUMENTS;
}

bool FormatFactory::exists(const String & name) const
{
    return dict.contains(boost::to_lower_copy(name));
}

const FormatFactory::Creators & FormatFactory::getCreators(const String & name) const
{
    auto it = dict.find(boost::to_lower_copy(name));
    if (dict.end() != it)
        return it->second;
    auto hints = this->getHints(name);
    auto hint_string = hints.empty() ? "" : fmt::format(". Maybe you meant: {}", toString(hints));
    throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown format {}{}", name, hint_string);
}

FormatFactory::Creators & FormatFactory::getOrCreateCreators(const String & name)
{
    String lower_case = boost::to_lower_copy(name);
    auto it = dict.find(lower_case);
    if (dict.end() != it)
        return it->second;

    auto & creators = dict[lower_case];
    creators.name = name;
    return creators;
}

FormatSettings getFormatSettings(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    return getFormatSettings(context, settings);
}

FormatSettings::ArrowUnsupportedTypes getArrowUnsupportedTypesMode(const Settings & settings)
{
    if (settings[Setting::output_format_arrow_unsupported_types].changed
        || !settings[Setting::output_format_arrow_unsupported_types_as_binary].changed)
        return settings[Setting::output_format_arrow_unsupported_types];

    return settings[Setting::output_format_arrow_unsupported_types_as_binary]
        ? FormatSettings::ArrowUnsupportedTypes::BINARY
        : FormatSettings::ArrowUnsupportedTypes::THROW;
}

FormatSettings getFormatSettings(const ContextPtr & context, const Settings & settings)
{
    FormatSettings format_settings;

    /// From the supplied settings rather than the ambient context, because storage engines build
    /// persistent format settings from a copied `Settings`. An empty value means the server's zone.
    const String & session_timezone = settings[Setting::session_timezone].value;
    format_settings.session_time_zone
        = session_timezone.empty() ? &DateLUT::serverTimezoneInstance() : &DateLUT::instance(session_timezone);

    format_settings.avro.allow_missing_fields = settings[Setting::input_format_avro_allow_missing_fields];
    format_settings.avro.output_codec = settings[Setting::output_format_avro_codec];
    format_settings.puffin.output_blob_type = settings[Setting::output_format_puffin_blob_type];
    format_settings.puffin.output_field_ids = settings[Setting::output_format_puffin_field_ids];
    format_settings.puffin.output_snapshot_id = settings[Setting::output_format_puffin_snapshot_id];
    format_settings.puffin.output_sequence_number = settings[Setting::output_format_puffin_sequence_number];
    format_settings.avro.output_sync_interval = settings[Setting::output_format_avro_sync_interval];
    format_settings.avro.schema_registry_url = settings[Setting::format_avro_schema_registry_url].toString();
    /// `doSettingsSanityCheckClamp` bounds these at apply time, but it does not run for
    /// `ApplicationType::CLIENT`, which builds format settings of its own for every statement and
    /// reaches the registry when it parses `INSERT ... FROM INFILE`. Clamp here to cover it too.
    format_settings.avro.schema_registry_timeouts.connection_timeout
        = std::min<UInt64>(settings[Setting::format_avro_schema_registry_connection_timeout], MAX_SCHEMA_REGISTRY_TIMEOUT_SECONDS);
    format_settings.avro.schema_registry_timeouts.send_timeout
        = std::min<UInt64>(settings[Setting::format_avro_schema_registry_send_timeout], MAX_SCHEMA_REGISTRY_TIMEOUT_SECONDS);
    format_settings.avro.schema_registry_timeouts.receive_timeout
        = std::min<UInt64>(settings[Setting::format_avro_schema_registry_receive_timeout], MAX_SCHEMA_REGISTRY_TIMEOUT_SECONDS);
    format_settings.avro.schema_registry_retry.max_retries
        = std::min<UInt64>(settings[Setting::format_avro_schema_registry_max_retries], MAX_SCHEMA_REGISTRY_RETRIES);
    format_settings.avro.schema_registry_retry.initial_backoff_ms
        = std::min<UInt64>(settings[Setting::format_avro_schema_registry_retry_initial_backoff_ms], MAX_SCHEMA_REGISTRY_INITIAL_BACKOFF_MS);
    format_settings.avro.string_column_pattern = settings[Setting::output_format_avro_string_column_pattern].toString();
    format_settings.avro.output_rows_in_file = settings[Setting::output_format_avro_rows_in_file];
    format_settings.avro.output_confluent_subject = settings[Setting::output_format_avro_confluent_subject].toString();
    format_settings.csv.allow_double_quotes = settings[Setting::format_csv_allow_double_quotes];
    format_settings.csv.allow_single_quotes = settings[Setting::format_csv_allow_single_quotes];
    format_settings.csv.serialize_tuple_into_separate_columns = settings[Setting::output_format_csv_serialize_tuple_into_separate_columns];
    format_settings.csv.header_serialize_tuple_into_separate_columns = settings[Setting::output_format_csv_header_serialize_tuple_into_separate_columns];
    format_settings.csv.deserialize_separate_columns_into_tuple = settings[Setting::input_format_csv_deserialize_separate_columns_into_tuple];
    format_settings.csv.crlf_end_of_line = settings[Setting::output_format_csv_crlf_end_of_line];
    format_settings.csv.allow_cr_end_of_line = settings[Setting::input_format_csv_allow_cr_end_of_line];
    format_settings.csv.delimiter = settings[Setting::format_csv_delimiter];
    format_settings.csv.tuple_delimiter = settings[Setting::format_csv_delimiter];
    format_settings.csv.empty_as_default = settings[Setting::input_format_csv_empty_as_default];
    format_settings.csv.missing_nullable_as_empty_string = settings[Setting::input_format_csv_missing_nullable_as_empty_string];
    format_settings.csv.enum_as_number = settings[Setting::input_format_csv_enum_as_number];
    format_settings.csv.null_representation = settings[Setting::format_csv_null_representation];
    format_settings.csv.arrays_as_nested_csv = settings[Setting::input_format_csv_arrays_as_nested_csv];
    format_settings.csv.use_best_effort_in_schema_inference = settings[Setting::input_format_csv_use_best_effort_in_schema_inference];
    format_settings.csv.skip_first_lines = settings[Setting::input_format_csv_skip_first_lines];
    format_settings.csv.try_detect_header = settings[Setting::input_format_csv_detect_header];
    format_settings.csv.skip_trailing_empty_lines = settings[Setting::input_format_csv_skip_trailing_empty_lines];
    format_settings.csv.trim_whitespaces = settings[Setting::input_format_csv_trim_whitespaces];
    format_settings.csv.allow_whitespace_or_tab_as_delimiter = settings[Setting::input_format_csv_allow_whitespace_or_tab_as_delimiter];
    format_settings.csv.allow_variable_number_of_columns = settings[Setting::input_format_csv_allow_variable_number_of_columns];
    format_settings.csv.use_default_on_bad_values = settings[Setting::input_format_csv_use_default_on_bad_values];
    format_settings.csv.try_infer_numbers_from_strings = settings[Setting::input_format_csv_try_infer_numbers_from_strings];
    format_settings.csv.try_infer_strings_from_quoted_tuples = settings[Setting::input_format_csv_try_infer_strings_from_quoted_tuples];
    format_settings.hive_text.fields_delimiter = settings[Setting::input_format_hive_text_fields_delimiter];
    format_settings.hive_text.collection_items_delimiter = settings[Setting::input_format_hive_text_collection_items_delimiter];
    format_settings.hive_text.map_keys_delimiter = settings[Setting::input_format_hive_text_map_keys_delimiter];
    format_settings.hive_text.allow_variable_number_of_columns = settings[Setting::input_format_hive_text_allow_variable_number_of_columns];
    format_settings.hive_text.rows_delimiter = settings[Setting::format_hive_text_rows_delimiter];
    format_settings.custom.escaping_rule = settings[Setting::format_custom_escaping_rule];
    format_settings.custom.field_delimiter = settings[Setting::format_custom_field_delimiter];
    format_settings.custom.result_after_delimiter = settings[Setting::format_custom_result_after_delimiter];
    format_settings.custom.result_before_delimiter = settings[Setting::format_custom_result_before_delimiter];
    format_settings.custom.row_after_delimiter = settings[Setting::format_custom_row_after_delimiter];
    format_settings.custom.row_before_delimiter = settings[Setting::format_custom_row_before_delimiter];
    format_settings.custom.row_between_delimiter = settings[Setting::format_custom_row_between_delimiter];
    format_settings.custom.try_detect_header = settings[Setting::input_format_custom_detect_header];
    format_settings.custom.skip_trailing_empty_lines = settings[Setting::input_format_custom_skip_trailing_empty_lines];
    format_settings.custom.allow_variable_number_of_columns = settings[Setting::input_format_custom_allow_variable_number_of_columns];
    format_settings.date_time_input_format = settings[Setting::date_time_input_format];
    format_settings.date_time_output_format = settings[Setting::date_time_output_format];
    format_settings.date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = settings[Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands];
    format_settings.read_datetime_number_as_raw_value = settings[Setting::input_format_read_datetime_number_as_raw_value];
    format_settings.interval_output_format = settings[Setting::interval_output_format];
    format_settings.input_format_ipv4_default_on_conversion_error = settings[Setting::input_format_ipv4_default_on_conversion_error];
    format_settings.input_format_ipv6_default_on_conversion_error = settings[Setting::input_format_ipv6_default_on_conversion_error];
    format_settings.check_conversion_from_numbers_to_enum = settings[Setting::check_conversion_from_numbers_to_enum];
    format_settings.bool_true_representation = settings[Setting::bool_true_representation];
    format_settings.bool_false_representation = settings[Setting::bool_false_representation];
    format_settings.import_nested_json = settings[Setting::input_format_import_nested_json];
    format_settings.input_allow_errors_num = settings[Setting::input_format_allow_errors_num];
    format_settings.input_allow_errors_ratio = settings[Setting::input_format_allow_errors_ratio];
    format_settings.json_max_string_column_growth_step = settings[Setting::input_format_json_max_string_column_growth_step];
    format_settings.json.max_depth = settings[Setting::input_format_json_max_depth];
    format_settings.json.array_of_rows = settings[Setting::output_format_json_array_of_rows];
    format_settings.json.escape_forward_slashes = settings[Setting::output_format_json_escape_forward_slashes];
    format_settings.json.write_named_tuples_as_objects = settings[Setting::output_format_json_named_tuples_as_objects];
    format_settings.json.skip_null_value_in_named_tuples = settings[Setting::output_format_json_skip_null_value_in_named_tuples];
    format_settings.json.read_named_tuples_as_objects = settings[Setting::input_format_json_named_tuples_as_objects];
    format_settings.json.use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = settings[Setting::input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects];
    format_settings.json.defaults_for_missing_elements_in_named_tuple = settings[Setting::input_format_json_defaults_for_missing_elements_in_named_tuple];
    format_settings.json.ignore_unknown_keys_in_named_tuple = settings[Setting::input_format_json_ignore_unknown_keys_in_named_tuple];
    format_settings.json.quote_64bit_integers = settings[Setting::output_format_json_quote_64bit_integers];
    format_settings.json.quote_64bit_floats = settings[Setting::output_format_json_quote_64bit_floats];
    format_settings.json.quote_denormals = settings[Setting::output_format_json_quote_denormals];
    format_settings.json.quote_decimals = settings[Setting::output_format_json_quote_decimals];
    format_settings.json.read_bools_as_numbers = settings[Setting::input_format_json_read_bools_as_numbers];
    format_settings.json.read_bools_as_strings = settings[Setting::input_format_json_read_bools_as_strings];
    format_settings.json.read_numbers_as_strings = settings[Setting::input_format_json_read_numbers_as_strings];
    format_settings.json.read_objects_as_strings = settings[Setting::input_format_json_read_objects_as_strings];
    format_settings.json.read_arrays_as_strings = settings[Setting::input_format_json_read_arrays_as_strings];
    format_settings.json.try_infer_numbers_from_strings = settings[Setting::input_format_json_try_infer_numbers_from_strings];
    format_settings.json.infer_incomplete_types_as_strings = settings[Setting::input_format_json_infer_incomplete_types_as_strings];
    format_settings.json.validate_types_from_metadata = settings[Setting::input_format_json_validate_types_from_metadata];
    format_settings.json.validate_utf8 = settings[Setting::output_format_json_validate_utf8];
    format_settings.json_object_each_row.column_for_object_name = settings[Setting::format_json_object_each_row_column_for_object_name];
    format_settings.json.compact_allow_variable_number_of_columns = settings[Setting::input_format_json_compact_allow_variable_number_of_columns];
    format_settings.json.try_infer_objects_as_tuples = settings[Setting::input_format_json_try_infer_named_tuples_from_objects];
    format_settings.json.throw_on_bad_escape_sequence = settings[Setting::input_format_json_throw_on_bad_escape_sequence];
    format_settings.json.ignore_unnecessary_fields = settings[Setting::input_format_json_ignore_unnecessary_fields];
    format_settings.json.empty_as_default = settings[Setting::input_format_json_empty_as_default];
    format_settings.json.type_json_skip_invalid_typed_paths = settings[Setting::type_json_skip_invalid_typed_paths];
    format_settings.json.type_json_skip_duplicated_paths = settings[Setting::type_json_skip_duplicated_paths];
    format_settings.json.type_json_skip_null_typed_paths = settings[Setting::type_json_skip_null_typed_paths];
    format_settings.json.max_dynamic_subcolumns_in_json_type_parsing = settings[Setting::max_dynamic_subcolumns_in_json_type_parsing].valueOrNullopt();
    format_settings.json.type_json_allow_duplicated_key_with_literal_and_nested_object = settings[Setting::type_json_allow_duplicated_key_with_literal_and_nested_object];
    format_settings.json.type_json_skip_duplicate_key_detection = settings[Setting::type_json_skip_duplicate_key_detection];
    format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp = settings[Setting::type_json_use_partial_match_to_skip_paths_by_regexp];
    format_settings.json.pretty_print = settings[Setting::output_format_json_pretty_print];
    format_settings.json.infer_array_of_dynamic_from_array_of_different_values = settings[Setting::input_format_json_infer_array_of_dynamic_from_array_of_different_types];
    format_settings.json.write_map_as_array_of_tuples = settings[Setting::output_format_json_map_as_array_of_tuples];
    format_settings.json.read_map_as_array_of_tuples = settings[Setting::input_format_json_map_as_array_of_tuples];
    format_settings.json.json_type_escape_dots_in_keys = settings[Setting::json_type_escape_dots_in_keys];
    format_settings.json.max_row_size_for_json_each_row = settings[Setting::input_format_json_max_object_size];
    format_settings.null_as_default = settings[Setting::input_format_null_as_default];
    format_settings.text_batch_parsing = settings[Setting::input_format_text_batch_parsing];
    format_settings.force_null_for_omitted_fields = settings[Setting::input_format_force_null_for_omitted_fields];
    format_settings.decimal_trailing_zeros = settings[Setting::output_format_decimal_trailing_zeros];
    format_settings.always_write_decimal_point_in_float_and_decimal = settings[Setting::output_format_always_write_decimal_point_in_float_and_decimal];
    format_settings.float_precision = settings[Setting::output_format_float_precision];
    format_settings.trim_fixed_string = settings[Setting::output_format_trim_fixed_string];
    format_settings.parquet.row_group_rows = settings[Setting::output_format_parquet_row_group_size];
    format_settings.parquet.row_group_bytes = settings[Setting::output_format_parquet_row_group_size_bytes];

    format_settings.parquet.case_insensitive_column_matching = settings[Setting::input_format_parquet_case_insensitive_column_matching];
    format_settings.parquet.preserve_order = settings[Setting::input_format_parquet_preserve_order];
    format_settings.parquet.filter_push_down = settings[Setting::input_format_parquet_filter_push_down];
    format_settings.parquet.skip_prewhere_for_matching_row_groups = settings[Setting::input_format_parquet_skip_prewhere_for_matching_row_groups];
    format_settings.parquet.bloom_filter_push_down = settings[Setting::input_format_parquet_bloom_filter_push_down];
    format_settings.parquet.dictionary_filter_push_down = settings[Setting::input_format_parquet_dictionary_filter_push_down];
    format_settings.parquet.footer_read_size = settings[Setting::input_format_parquet_footer_read_size];
    format_settings.parquet.page_filter_push_down = settings[Setting::input_format_parquet_page_filter_push_down];
    format_settings.parquet.spatial_filter_push_down = settings[Setting::input_format_parquet_spatial_filter_push_down];
    format_settings.parquet.use_offset_index = settings[Setting::input_format_parquet_use_offset_index];
    format_settings.parquet.apply_string_filters = settings[Setting::apply_string_filters_during_scan];

    format_settings.parquet.enable_json_parsing = settings[Setting::input_format_parquet_enable_json_parsing];
    format_settings.parquet.memory_low_watermark = settings[Setting::input_format_parquet_memory_low_watermark];
    format_settings.parquet.memory_high_watermark = settings[Setting::input_format_parquet_memory_high_watermark];
    format_settings.parquet.allow_missing_columns = settings[Setting::input_format_parquet_allow_missing_columns];
    format_settings.parquet.skip_columns_with_unsupported_types_in_schema_inference = settings[Setting::input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference];
    format_settings.parquet.output_string_as_string = settings[Setting::output_format_parquet_string_as_string];
    format_settings.parquet.output_fixed_string_as_fixed_byte_array = settings[Setting::output_format_parquet_fixed_string_as_fixed_byte_array];
    format_settings.parquet.output_wide_integer_as_decimal = settings[Setting::output_format_parquet_wide_integer_as_decimal];
    format_settings.parquet.output_datetime_as_uint32 = settings[Setting::output_format_parquet_datetime_as_uint32];
    format_settings.parquet.output_date_as_uint16 = settings[Setting::output_format_parquet_date_as_uint16];
    format_settings.parquet.max_dictionary_size = settings[Setting::output_format_parquet_max_dictionary_size];
    format_settings.parquet.output_enum_as_byte_array = settings[Setting::output_format_parquet_enum_as_byte_array];
    format_settings.parquet.write_checksums = settings[Setting::output_format_parquet_write_checksums];
    format_settings.parquet.use_alp_encoding = settings[Setting::output_format_parquet_use_alp_encoding];
    format_settings.parquet.use_data_page_v2 = settings[Setting::output_format_parquet_use_data_page_v2];
    format_settings.parquet.max_block_size = settings[Setting::input_format_parquet_max_block_size];
    format_settings.parquet.prefer_block_bytes = settings[Setting::input_format_parquet_prefer_block_bytes];
    format_settings.parquet.output_compression_method = settings[Setting::output_format_parquet_compression_method];
    format_settings.parquet.output_compression_level = settings[Setting::output_format_compression_level];


    format_settings.parquet.parallel_encoding = settings[Setting::output_format_parquet_parallel_encoding];
    format_settings.parquet.data_page_size = settings[Setting::output_format_parquet_data_page_size];
    format_settings.parquet.data_page_row_limit = settings[Setting::output_format_parquet_data_page_row_limit];
    format_settings.parquet.write_batch_size = settings[Setting::output_format_parquet_batch_size];
    format_settings.parquet.write_page_index = settings[Setting::output_format_parquet_write_page_index];
    format_settings.parquet.write_bloom_filter = settings[Setting::output_format_parquet_write_bloom_filter];
    format_settings.parquet.bloom_filter_bits_per_value = settings[Setting::output_format_parquet_bloom_filter_bits_per_value];
    format_settings.parquet.bloom_filter_flush_threshold_bytes = settings[Setting::output_format_parquet_bloom_filter_flush_threshold_bytes];
    format_settings.parquet.local_read_min_bytes_for_seek = settings[Setting::input_format_parquet_local_file_min_bytes_for_seek];
    format_settings.parquet.adaptive_remote_min_bytes_for_seek = settings[Setting::input_format_parquet_adaptive_remote_min_bytes_for_seek];
    format_settings.parquet.filesystem_cache_min_bytes_for_seek = settings[Setting::input_format_parquet_filesystem_cache_min_bytes_for_seek];
    format_settings.parquet.filesystem_cache_min_column_chunk_bytes_for_page_read
        = settings[Setting::input_format_parquet_filesystem_cache_min_column_chunk_bytes_for_page_read];
    format_settings.parquet.enable_row_group_prefetch = settings[Setting::input_format_parquet_enable_row_group_prefetch];
    format_settings.parquet.verify_checksums = settings[Setting::input_format_parquet_verify_checksums];
    format_settings.parquet.local_time_as_utc = settings[Setting::input_format_parquet_local_time_as_utc];
    format_settings.parquet.allow_geoparquet_parser = settings[Setting::input_format_parquet_allow_geoparquet_parser];
    format_settings.parquet.detect_variant_by_structure = settings[Setting::input_format_parquet_detect_variant_by_structure];
    format_settings.parquet.write_geometadata = settings[Setting::output_format_parquet_geometadata];
    format_settings.parquet.write_geometry_logical_type = settings[Setting::output_format_parquet_geometry_logical_type];
    format_settings.parquet.write_file_logical_type = settings[Setting::output_format_parquet_write_file_logical_type];
    if (auto memory_limit = total_memory_tracker.getHardLimit(); memory_limit > 0)
    {
        /// Use 90% of the hard limit as the budget for computing caps. This ensures the pipeline's
        /// natural consumption stays below the hard limit, leaving headroom for spikes and overhead.
        size_t budget = static_cast<size_t>(static_cast<double>(memory_limit) * 0.9);
        format_settings.parquet.memory_high_watermark = std::min<size_t>(
            format_settings.parquet.memory_high_watermark, budget / 8);
        /// The reader does not hold one block of `prefer_block_bytes` but a whole pipeline of them:
        /// prefetched, decoded and ready-to-deliver row subgroups across the row groups it reads in
        /// parallel, and downstream (for an `INSERT`) the blocks the squashing stage has accumulated
        /// so far. Measured on a 105-column table, the default 16 MiB preferred block size costs about
        /// 290 MiB of live reader memory, so the cap has to be a much smaller fraction of the budget
        /// than the block size alone suggests. With the default setting it binds only below about 4.4 GiB.
        format_settings.parquet.prefer_block_bytes = std::min<size_t>(
            format_settings.parquet.prefer_block_bytes, budget / 256);
    }
    format_settings.pretty.charset = settings[Setting::output_format_pretty_grid_charset].toString() == "ASCII" ? FormatSettings::Pretty::Charset::ASCII : FormatSettings::Pretty::Charset::UTF8;
    format_settings.pretty.color = settings[Setting::output_format_pretty_color].valueOr(2);
    format_settings.pretty.glue_chunks = settings[Setting::output_format_pretty_glue_chunks].valueOr(2);
    format_settings.pretty.max_column_pad_width = settings[Setting::output_format_pretty_max_column_pad_width];
    format_settings.pretty.max_rows = settings[Setting::output_format_pretty_max_rows];
    format_settings.pretty.max_column_name_width_cut_to = settings[Setting::output_format_pretty_max_column_name_width_cut_to];
    format_settings.pretty.max_column_name_width_min_chars_to_cut = settings[Setting::output_format_pretty_max_column_name_width_min_chars_to_cut];
    format_settings.pretty.max_value_width = settings[Setting::output_format_pretty_max_value_width];
    format_settings.pretty.max_value_width_apply_for_single_value = settings[Setting::output_format_pretty_max_value_width_apply_for_single_value];
    format_settings.pretty.highlight_digit_groups = settings[Setting::output_format_pretty_highlight_digit_groups];
    format_settings.pretty.row_numbers = settings[Setting::output_format_pretty_row_numbers];
    format_settings.pretty.use_nbsp_for_padding = settings[Setting::output_format_pretty_use_nbsp_for_padding];
    format_settings.pretty.single_large_number_tip_threshold = settings[Setting::output_format_pretty_single_large_number_tip_threshold];
    format_settings.pretty.display_footer_column_names = settings[Setting::output_format_pretty_display_footer_column_names];
    format_settings.pretty.display_footer_column_names_min_rows = settings[Setting::output_format_pretty_display_footer_column_names_min_rows];
    format_settings.pretty.squash_consecutive_ms = settings[Setting::output_format_pretty_squash_consecutive_ms];
    format_settings.pretty.squash_max_wait_ms = settings[Setting::output_format_pretty_squash_max_wait_ms];
    format_settings.pretty.highlight_trailing_spaces = settings[Setting::output_format_pretty_highlight_trailing_spaces];
    format_settings.pretty.display_control_characters = settings[Setting::output_format_pretty_display_control_characters];
    format_settings.pretty.multiline_fields = settings[Setting::output_format_pretty_multiline_fields];
    format_settings.pretty.fallback_to_vertical = settings[Setting::output_format_pretty_fallback_to_vertical];
    format_settings.pretty.fallback_to_vertical_max_rows_per_chunk = settings[Setting::output_format_pretty_fallback_to_vertical_max_rows_per_chunk];
    format_settings.pretty.fallback_to_vertical_min_table_width = settings[Setting::output_format_pretty_fallback_to_vertical_min_table_width];
    format_settings.pretty.fallback_to_vertical_min_columns = settings[Setting::output_format_pretty_fallback_to_vertical_min_columns];
    format_settings.pretty.named_tuples_as_json = settings[Setting::output_format_pretty_named_tuples_as_json];
    format_settings.pretty.named_tuples_as_subcolumns = settings[Setting::output_format_pretty_named_tuples_as_subcolumns];
    format_settings.protobuf.input_flatten_google_wrappers = settings[Setting::input_format_protobuf_flatten_google_wrappers];
    format_settings.protobuf.output_nullables_with_google_wrappers = settings[Setting::output_format_protobuf_nullables_with_google_wrappers];
    format_settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference = settings[Setting::input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference];
    format_settings.protobuf.use_autogenerated_schema = settings[Setting::format_protobuf_use_autogenerated_schema];
    format_settings.protobuf.google_protos_path = context->getGoogleProtosPath();
    format_settings.protobuf.oneof_presence = settings[Setting::input_format_protobuf_oneof_presence];
    format_settings.regexp.escaping_rule = settings[Setting::format_regexp_escaping_rule];
    format_settings.regexp.regexp = settings[Setting::format_regexp];
    format_settings.regexp.skip_unmatched = settings[Setting::format_regexp_skip_unmatched];
    format_settings.schema.format_schema_source = settings[Setting::format_schema_source];
    format_settings.schema.format_schema = settings[Setting::format_schema];
    format_settings.schema.format_schema_message_name = settings[Setting::format_schema_message_name];
    format_settings.schema.format_schema_path = context->getFormatSchemaPath();
    format_settings.schema.is_server = context->hasGlobalContext() && (context->getGlobalContext()->getApplicationType() == Context::ApplicationType::SERVER);
    format_settings.schema.output_format_schema = settings[Setting::output_format_schema];
    format_settings.skip_duplicated_fields = settings[Setting::input_format_skip_duplicated_fields];
    format_settings.skip_unknown_fields = settings[Setting::input_format_skip_unknown_fields];
    format_settings.template_settings.resultset_format = settings[Setting::format_template_resultset];
    format_settings.template_settings.row_between_delimiter = settings[Setting::format_template_rows_between_delimiter];
    format_settings.template_settings.row_format = settings[Setting::format_template_row];
    format_settings.template_settings.row_format_template = settings[Setting::format_template_row_format];
    format_settings.template_settings.resultset_format_template = settings[Setting::format_template_resultset_format];
    format_settings.tsv.crlf_end_of_line = settings[Setting::output_format_tsv_crlf_end_of_line];
    format_settings.tsv.empty_as_default = settings[Setting::input_format_tsv_empty_as_default];
    format_settings.tsv.enum_as_number = settings[Setting::input_format_tsv_enum_as_number];
    format_settings.tsv.null_representation = settings[Setting::format_tsv_null_representation];
    format_settings.tsv.use_best_effort_in_schema_inference = settings[Setting::input_format_tsv_use_best_effort_in_schema_inference];
    format_settings.tsv.skip_first_lines = settings[Setting::input_format_tsv_skip_first_lines];
    format_settings.tsv.try_detect_header = settings[Setting::input_format_tsv_detect_header];
    format_settings.tsv.skip_trailing_empty_lines = settings[Setting::input_format_tsv_skip_trailing_empty_lines];
    format_settings.tsv.allow_variable_number_of_columns = settings[Setting::input_format_tsv_allow_variable_number_of_columns];
    format_settings.tsv.crlf_end_of_line_input = settings[Setting::input_format_tsv_crlf_end_of_line];
    format_settings.values.accurate_types_of_literals = settings[Setting::input_format_values_accurate_types_of_literals];
    format_settings.values.deduce_templates_of_expressions = settings[Setting::input_format_values_deduce_templates_of_expressions];
    format_settings.values.interpret_expressions = settings[Setting::input_format_values_interpret_expressions];
    format_settings.values.escape_quote_with_quote = settings[Setting::output_format_values_escape_quote_with_quote];
    format_settings.with_names_use_header = settings[Setting::input_format_with_names_use_header];
    format_settings.with_types_use_header = settings[Setting::input_format_with_types_use_header];
    format_settings.write_statistics = settings[Setting::output_format_write_statistics];
    format_settings.write_utf8_bom = settings[Setting::output_format_write_utf8_bom];
    format_settings.into_outfile_create_parent_directories = settings[Setting::into_outfile_create_parent_directories];
    format_settings.arrow.low_cardinality_as_dictionary = settings[Setting::output_format_arrow_low_cardinality_as_dictionary];
    format_settings.arrow.use_signed_indexes_for_dictionary = settings[Setting::output_format_arrow_use_signed_indexes_for_dictionary];
    format_settings.arrow.use_64_bit_indexes_for_dictionary = settings[Setting::output_format_arrow_use_64_bit_indexes_for_dictionary];
    format_settings.arrow.allow_missing_columns = settings[Setting::input_format_arrow_allow_missing_columns];
    format_settings.arrow.skip_columns_with_unsupported_types_in_schema_inference = settings[Setting::input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference];
    format_settings.arrow.skip_columns_with_unsupported_types_in_schema_inference = settings[Setting::input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference];
    format_settings.arrow.case_insensitive_column_matching = settings[Setting::input_format_arrow_case_insensitive_column_matching];
    format_settings.arrow.output_string_as_string = settings[Setting::output_format_arrow_string_as_string];
    format_settings.arrow.output_fixed_string_as_fixed_byte_array = settings[Setting::output_format_arrow_fixed_string_as_fixed_byte_array];
    format_settings.arrow.output_compression_method = settings[Setting::output_format_arrow_compression_method];
    format_settings.arrow.output_date_as_uint16 = settings[Setting::output_format_arrow_date_as_uint16];
    format_settings.arrow.output_variant_as_json_string = settings[Setting::output_format_arrow_variant_as_json_string];
    format_settings.arrow.output_uuid_as_fixed_byte_array = settings[Setting::output_format_arrow_uuid_as_fixed_byte_array];
    format_settings.arrow.output_unsupported_types = getArrowUnsupportedTypesMode(settings);
    format_settings.arrow.row_group_size = settings[Setting::output_format_arrow_row_group_size];
    format_settings.arrow.output_record_batch_rows = settings[Setting::output_format_arrow_record_batch_size];
    format_settings.arrow.output_record_batch_bytes = settings[Setting::output_format_arrow_record_batch_size_bytes];
    format_settings.arrow.output_max_record_batch_bytes = settings[Setting::output_format_arrow_max_record_batch_size_bytes];
    format_settings.orc.allow_missing_columns = settings[Setting::input_format_orc_allow_missing_columns];
    format_settings.orc.row_batch_size = settings[Setting::input_format_orc_row_batch_size];
    format_settings.mcap.allow_truncated_file = settings[Setting::input_format_mcap_allow_truncated_file];
    format_settings.pcap.max_block_size = settings[Setting::input_format_pcap_max_block_size];
    format_settings.pcap.prefer_block_bytes = settings[Setting::input_format_pcap_prefer_block_bytes];
    format_settings.orc.skip_columns_with_unsupported_types_in_schema_inference = settings[Setting::input_format_orc_skip_columns_with_unsupported_types_in_schema_inference];
    format_settings.orc.dictionary_as_low_cardinality = settings[Setting::input_format_orc_dictionary_as_low_cardinality];
    format_settings.orc.case_insensitive_column_matching = settings[Setting::input_format_orc_case_insensitive_column_matching];
    format_settings.orc.output_string_as_string = settings[Setting::output_format_orc_string_as_string];
    format_settings.orc.output_compression_method = settings[Setting::output_format_orc_compression_method];
    format_settings.orc.output_row_index_stride = settings[Setting::output_format_orc_row_index_stride];
    format_settings.orc.output_dictionary_key_size_threshold = settings[Setting::output_format_orc_dictionary_key_size_threshold];
    format_settings.orc.output_compression_block_size = settings[Setting::output_format_orc_compression_block_size];
    format_settings.orc.filter_push_down = settings[Setting::input_format_orc_filter_push_down];
    format_settings.orc.reader_time_zone_name = settings[Setting::input_format_orc_reader_time_zone_name];
    format_settings.orc.writer_time_zone_name = settings[Setting::output_format_orc_writer_time_zone_name];
    format_settings.vortex.filter_push_down = settings[Setting::input_format_vortex_filter_push_down];
    format_settings.vortex.preserve_order = settings[Setting::input_format_vortex_preserve_order];
    format_settings.vortex.max_block_size = settings[Setting::input_format_vortex_max_block_size];
    format_settings.vortex.output_string_as_string = settings[Setting::output_format_vortex_string_as_string];
    format_settings.vortex.output_compression = settings[Setting::output_format_vortex_compression];
    format_settings.vortex.parallel_encoding = settings[Setting::output_format_vortex_parallel_encoding];
    for (const auto & entry : settings[Setting::output_format_vortex_compression_by_column].value)
    {
        const auto & pair = entry.safeGet<Tuple>();
        format_settings.vortex.output_compression_by_column.emplace_back(pair[0].safeGet<String>(), pair[1].safeGet<String>());
    }
    format_settings.defaults_for_omitted_fields = settings[Setting::input_format_defaults_for_omitted_fields];
    format_settings.capn_proto.enum_comparing_mode = settings[Setting::format_capn_proto_enum_comparising_mode];
    format_settings.capn_proto.skip_fields_with_unsupported_types_in_schema_inference = settings[Setting::input_format_capn_proto_skip_fields_with_unsupported_types_in_schema_inference];
    format_settings.capn_proto.use_autogenerated_schema = settings[Setting::format_capn_proto_use_autogenerated_schema];
    format_settings.capn_proto.max_message_size = settings[Setting::format_capn_proto_max_message_size];
    format_settings.seekable_read = settings[Setting::input_format_allow_seeks];
    format_settings.msgpack.number_of_columns = settings[Setting::input_format_msgpack_number_of_columns];
    format_settings.msgpack.output_uuid_representation = settings[Setting::output_format_msgpack_uuid_representation];
    format_settings.max_rows_to_read_for_schema_inference = settings[Setting::input_format_max_rows_to_read_for_schema_inference];
    format_settings.max_bytes_to_read_for_schema_inference = settings[Setting::input_format_max_bytes_to_read_for_schema_inference];
    format_settings.column_names_for_schema_inference = settings[Setting::column_names_for_schema_inference];
    format_settings.schema_inference_hints = settings[Setting::schema_inference_hints];
    format_settings.schema_inference_make_columns_nullable = settings[Setting::schema_inference_make_columns_nullable].valueOr(2);
    format_settings.schema_inference_make_json_columns_nullable = settings[Setting::schema_inference_make_json_columns_nullable];
    format_settings.schema_inference_allow_nullable_tuple_type = settings[Setting::enable_nullable_tuple_type];
    format_settings.geojson.unsupported_geometry_handling = settings[Setting::input_format_geojson_unsupported_geometry_handling];
    format_settings.geojson.validate_geometry = settings[Setting::format_geojson_validate_geometry];
    format_settings.mysql_dump.table_name = settings[Setting::input_format_mysql_dump_table_name];
    format_settings.mysql_dump.map_column_names = settings[Setting::input_format_mysql_dump_map_column_names];
    format_settings.sql_insert.max_batch_size = settings[Setting::output_format_sql_insert_max_batch_size];
    format_settings.sql_insert.include_column_names = settings[Setting::output_format_sql_insert_include_column_names];
    format_settings.sql_insert.table_name = settings[Setting::output_format_sql_insert_table_name];
    format_settings.sql_insert.use_replace = settings[Setting::output_format_sql_insert_use_replace];
    format_settings.sql_insert.quote_names = settings[Setting::output_format_sql_insert_quote_names];
    format_settings.sqlite.input_table_name = settings[Setting::input_format_sqlite_table_name];
    format_settings.sqlite.output_table_name = settings[Setting::output_format_sqlite_table_name];
    format_settings.excel.sheet = settings[Setting::input_format_excel_sheet];
    format_settings.excel.range = settings[Setting::input_format_excel_range];
    if (auto header = settings[Setting::input_format_excel_header].valueOrNullopt())
    {
        if (*header > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of the setting 'input_format_excel_header' must be 0, 1 or 'auto', got {}", *header);
        format_settings.excel.header = *header != 0;
    }
    format_settings.excel.skip_empty_rows = settings[Setting::input_format_excel_skip_empty_rows];
    format_settings.excel.output_sheet_name = settings[Setting::output_format_xlsx_sheet_name];
    format_settings.excel.output_write_header = settings[Setting::output_format_xlsx_write_header];
    format_settings.precise_float_parsing = settings[Setting::precise_float_parsing];
    format_settings.try_infer_integers = settings[Setting::input_format_try_infer_integers];
    format_settings.try_infer_dates = settings[Setting::input_format_try_infer_dates];
    format_settings.try_infer_datetimes = settings[Setting::input_format_try_infer_datetimes];
    format_settings.try_infer_datetimes_only_datetime64 = settings[Setting::input_format_try_infer_datetimes_only_datetime64];
    format_settings.try_infer_exponent_floats = settings[Setting::input_format_try_infer_exponent_floats];
    format_settings.freeform_max_search_steps = settings[Setting::input_format_freeform_max_search_steps];
    format_settings.markdown.escape_special_characters = settings[Setting::output_format_markdown_escape_special_characters];
    format_settings.bson.output_string_as_string = settings[Setting::output_format_bson_string_as_string];
    format_settings.bson.skip_fields_with_unsupported_types_in_schema_inference = settings[Setting::input_format_bson_skip_fields_with_unsupported_types_in_schema_inference];
    format_settings.binary.max_binary_string_size = settings[Setting::format_binary_max_string_size];
    format_settings.binary.max_binary_array_size = settings[Setting::format_binary_max_array_size];
    format_settings.binary.max_object_size = settings[Setting::format_binary_max_object_size];
    format_settings.binary.encode_types_in_binary_format = settings[Setting::output_format_binary_encode_types_in_binary_format];
    format_settings.binary.decode_types_in_binary_format = settings[Setting::input_format_binary_decode_types_in_binary_format];
    format_settings.binary.write_json_as_string = settings[Setting::output_format_binary_write_json_as_string];
    format_settings.binary.read_json_as_string = settings[Setting::input_format_binary_read_json_as_string];
    format_settings.binary.max_binary_type_complexity = settings[Setting::input_format_binary_max_type_complexity];
    format_settings.native.allow_types_conversion = settings[Setting::input_format_native_allow_types_conversion];
    format_settings.native.encode_types_in_binary_format = settings[Setting::output_format_native_encode_types_in_binary_format];
    format_settings.native.decode_types_in_binary_format = settings[Setting::input_format_native_decode_types_in_binary_format];
    format_settings.native.write_json_as_string = settings[Setting::output_format_native_write_json_as_string];
    format_settings.native.use_flattened_dynamic_and_json_serialization = settings[Setting::output_format_native_use_flattened_dynamic_and_json_serialization];
    format_settings.native.write_header_for_empty_result = settings[Setting::output_format_native_write_header_for_empty_result];
    format_settings.max_parser_depth = settings[Setting::max_parser_depth];
    format_settings.date_time_overflow_behavior = settings[Setting::date_time_overflow_behavior];
    format_settings.try_infer_variant = settings[Setting::input_format_try_infer_variants];
    format_settings.image.width = settings[Setting::output_format_image_width];
    format_settings.image.height = settings[Setting::output_format_image_height];
    format_settings.image.terminal_mode = settings[Setting::output_format_image_terminal_mode];
    format_settings.image.time_multiplier_seconds = settings[Setting::output_format_image_time_multiplier_seconds];
    format_settings.image.time_divisor_seconds = settings[Setting::output_format_image_time_divisor_seconds];
    format_settings.image.streaming_animation = settings[Setting::output_format_image_streaming_animation];
    format_settings.chart.type = settings[Setting::chart_type];
    format_settings.chart.output = settings[Setting::chart_output];
    format_settings.chart.x = settings[Setting::chart_x];
    format_settings.chart.y = settings[Setting::chart_y];
    format_settings.chart.series = settings[Setting::chart_series];
    format_settings.chart.value = settings[Setting::chart_value];
    format_settings.chart.title = settings[Setting::chart_title];
    format_settings.chart.text_width = settings[Setting::chart_text_width];
    format_settings.chart.text_height = settings[Setting::chart_text_height];
    format_settings.chart.image_width = settings[Setting::chart_image_width];
    format_settings.chart.image_height = settings[Setting::chart_image_height];
    format_settings.chart.grid_size = settings[Setting::chart_grid_size];
    format_settings.chart.max_rows = settings[Setting::chart_max_rows];
    format_settings.client_protocol_version = context->getClientProtocolVersion();
    format_settings.allow_special_bool_values_inside_variant = settings[Setting::allow_special_bool_values_inside_variant];
    format_settings.max_block_size_bytes = settings[Setting::input_format_max_block_size_bytes];
    format_settings.max_block_wait_ms = settings[Setting::input_format_max_block_wait_ms];
    format_settings.connection_handling = settings[Setting::input_format_connection_handling];
    format_settings.aggregate_function_input_format = settings[Setting::aggregate_function_input_format];
    format_settings.allow_special_serialization_kinds = settings[Setting::allow_special_serialization_kinds_in_output_formats];
    format_settings.input_format_column_matching_case_sensitivity = settings[Setting::input_format_column_name_matching_mode];
    format_settings.detect_utf_bom = settings[Setting::input_format_detect_utf_bom];
    format_settings.utf_replace_invalid_sequences = settings[Setting::input_format_utf_replace_invalid_sequences];
    format_settings.source_settings_hash = getFormatSettingsHash(settings);

    /// Validate avro_schema_registry_url with RemoteHostFilter when non-empty and in Server context
    if (format_settings.schema.is_server)
    {
        const Poco::URI & avro_schema_registry_url = settings[Setting::format_avro_schema_registry_url];
        if (!avro_schema_registry_url.empty())
            context->getRemoteHostFilter().checkURL(avro_schema_registry_url);
    }

    if (context->getClientInfo().interface == ClientInfo::Interface::HTTP
        && context->getSettingsRef()[Setting::http_write_exception_in_output_format].value)
    {
        format_settings.json.valid_output_on_exception = true;
        format_settings.xml.valid_output_on_exception = true;
    }

    return format_settings;
}

FormatSettings getNativeWireFormatSettings(const ContextPtr & context)
{
    auto format_settings = getFormatSettings(context);
    if (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        format_settings.native.encode_types_in_binary_format = false;
        format_settings.native.decode_types_in_binary_format = false;
    }
    return format_settings;
}

namespace
{

template <typename Field>
constexpr bool is_integer_setting_field = false;

template <std::integral T>
constexpr bool is_integer_setting_field<SettingFieldNumber<T>> = true;

/// A name and a string value are each hashed with their length first, so a value cannot absorb the setting after it.
/// Not inlined, so that the checks of the unchanged settings in `getFormatSettingsHash` stay compact.
template <typename Field>
NO_INLINE void hashFormatSettingIfNotDefault(SipHash & hash, std::string_view name, const Field & field, const Field & default_value)
{
    /// Most of the format settings are integers and flags, and `compatibility` marks many of them as changed.
    /// The hash is calculated for every function that reads the format settings, so do not make strings of them.
    if constexpr (is_integer_setting_field<Field>)
    {
        if (field.value != default_value.value)
        {
            hash.update(name.size());
            hash.update(name);
            hash.update(field.value);
        }
    }
    else
    {
        String value = field.toString();
        if (value != default_value.toString())
        {
            hash.update(name.size());
            hash.update(name);
            hash.update(value.size());
            hash.update(value);
        }
    }
}

}

UInt64 getFormatSettingsHash(const Settings & settings)
{
    /// The settings `getFormatSettings` reads: every one of `FORMAT_FACTORY_SETTINGS`, so that a setting
    /// added there is covered without anyone remembering this place, plus the core settings it reads
    /// besides.
    ///
    /// A format setting is hashed only when its effective value differs from the declared default, so a
    /// session that spells a default explicitly shares the hash of a session that left it alone, and
    /// sessions at the defaults all share one hash. The `changed` flag is checked first, so only the
    /// few settings a session actually set are compared. The order is the declaration order, so the
    /// hash does not depend on the order the session set them in.
    SipHash hash;
#define HASH_FORMAT_SETTING_IF_NOT_DEFAULT(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    if (const auto & field = settings[Setting::NAME]; field.changed) [[unlikely]] \
        hashFormatSettingIfNotDefault(hash, #NAME, field, SettingField##TYPE{DEFAULT});
    /// No format setting has an alias, so the alias macro is never expanded (an alias names the same
    /// field as its setting anyway).
    FORMAT_FACTORY_SETTINGS(HASH_FORMAT_SETTING_IF_NOT_DEFAULT, HASH_FORMAT_SETTING_IF_NOT_DEFAULT)
#undef HASH_FORMAT_SETTING_IF_NOT_DEFAULT

    /// The core settings `getFormatSettings` reads besides; keep in step with the function above.
    hash.update(static_cast<UInt64>(settings[Setting::aggregate_function_input_format].value));
    hash.update(settings[Setting::allow_special_serialization_kinds_in_output_formats].value);
    hash.update(settings[Setting::enable_nullable_tuple_type].value);
    hash.update(settings[Setting::http_write_exception_in_output_format].value);
    hash.update(settings[Setting::max_parser_depth].value);
    return hash.get64();
}

FileBucketInfoPtr FormatFactory::getFileBucketInfo(const String & format)
{
    auto creator = getCreators(format);
    return creator.file_bucket_info_creator();
}

void FormatFactory::registerFileBucketInfo(const String & format, FileBucketInfoCreator bucket_info)
{
    chassert(bucket_info);
    auto & creators = getOrCreateCreators(format);
    if (creators.file_bucket_info_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Bucket splitter for format {} is already registered", format);
    creators.file_bucket_info_creator = std::move(bucket_info);
}

InputFormatPtr FormatFactory::getInputImpl(
    const String & name,
    ReadBuffer & _buf,
    const Block & sample,
    const ContextPtr & context,
    UInt64 max_block_size,
    const std::optional<RelativePathWithMetadata> & object_with_metadata,
    const std::optional<FormatSettings> & _format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    FormatFilterInfoPtr format_filter_info,
    bool is_remote_fs,
    CompressionMethod compression,
    bool need_only_count,
    const std::optional<UInt64> & max_block_size_bytes,
    const std::optional<UInt64> & min_block_size_rows,
    const std::optional<UInt64> & min_block_size_bytes) const
{
    const auto& creators = getCreators(name);
    if (!creators.input_creator && !creators.random_access_input_creator && !creators.random_access_input_creator_with_metadata)
        throw Exception(ErrorCodes::FORMAT_IS_NOT_SUITABLE_FOR_INPUT, "Format {} is not suitable for input", name);

    /// Some formats use this thread pool. Lazily initialize it.
    /// This doesn't affect server and clickhouse-local, they initialize threads pools on startup.
    getFormatParsingThreadPool().initializeWithDefaultSettingsIfNotInitialized();

    const FormatSettings format_settings = _format_settings ? *_format_settings : getFormatSettings(context);
    const Settings & settings = context->getSettingsRef();

    if (format_filter_info
        && (format_filter_info->prewhere_info || format_filter_info->row_level_filter)
        && ((!creators.random_access_input_creator && !creators.random_access_input_creator_with_metadata)
            || !creators.prewhere_support_checker || !creators.prewhere_support_checker(format_settings)))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} passed to format that doesn't support it",
            format_filter_info->prewhere_info ? "PREWHERE" : "ROW LEVEL FILTER");

    if (!parser_shared_resources)
        parser_shared_resources = std::make_shared<FormatParserSharedResources>(
            settings,
            /*num_streams_=*/1);

    if (format_settings.max_block_wait_ms > 0 && !format_settings.connection_handling)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting 'input_format_max_block_wait_ms' requires 'input_format_connection_handling' to be enabled");

    RowInputFormatParams row_input_format_params;
    row_input_format_params.max_block_size_rows = max_block_size;
    row_input_format_params.max_block_size_bytes =
        (max_block_size_bytes && *max_block_size_bytes > 0) ? *max_block_size_bytes : format_settings.max_block_size_bytes;
    row_input_format_params.min_block_size_rows = min_block_size_rows.value_or(0);
    row_input_format_params.min_block_size_bytes = min_block_size_bytes.value_or(0);
    row_input_format_params.max_block_wait_ms = format_settings.max_block_wait_ms;
    row_input_format_params.connection_handling = format_settings.connection_handling;
    row_input_format_params.allow_errors_num = format_settings.input_allow_errors_num;
    row_input_format_params.allow_errors_ratio = static_cast<double>(format_settings.input_allow_errors_ratio);
    row_input_format_params.max_execution_time = settings[Setting::max_execution_time];
    row_input_format_params.timeout_overflow_mode = settings[Setting::timeout_overflow_mode];

    if (context->hasQueryContext() && settings[Setting::log_queries])
        context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Format, name);

    // Add ParallelReadBuffer and decompression if needed.

    auto owned_buf = wrapReadBufferIfNeeded(_buf, compression, creators, format_settings, settings, is_remote_fs, parser_shared_resources);
    const bool detect_utf_bom = creators.is_text_input && format_settings.detect_utf_bom;
    if (detect_utf_bom)
    {
        if (owned_buf)
            owned_buf = std::make_unique<UTFConvertingReadBuffer>(std::move(owned_buf), format_settings.utf_replace_invalid_sequences);
        else
            owned_buf = std::make_unique<UTFConvertingReadBuffer>(_buf, format_settings.utf_replace_invalid_sequences);
    }
    auto & buf = owned_buf ? *owned_buf : _buf;

    /// With `aggregate_function_input_format` = 'value' or 'array', the format parses the values the aggregate functions take
    /// instead of their states, and a wrapper on top of it builds the states. See AggregateFunctionStatesFromValuesInputFormat.
    std::optional<Block> header_to_parse
        = AggregateFunctionStatesFromValuesInputFormat::getHeaderToParse(sample, format_settings.aggregate_function_input_format);
    const Block & format_sample = header_to_parse ? *header_to_parse : sample;

    // Decide whether to use ParallelParsingInputFormat.

    size_t max_parsing_threads = parser_shared_resources->getParsingThreadsPerReader();
    bool parallel_parsing = max_parsing_threads > 1 && settings[Setting::input_format_parallel_parsing]
        && creators.file_segmentation_engine_creator && !(creators.random_access_input_creator || creators.random_access_input_creator_with_metadata)
        && !need_only_count;

    /// Whether `min_chunk_bytes_for_parallel_parsing * max_parsing_threads * 2` exceeds the memory limit, without overflowing.
    auto exceeds_memory_limit = [&](UInt64 memory_limit)
    {
        const UInt64 min_chunk_bytes = settings[Setting::min_chunk_bytes_for_parallel_parsing];
        return memory_limit && min_chunk_bytes && max_parsing_threads > memory_limit / min_chunk_bytes / 2;
    };

    if (exceeds_memory_limit(settings[Setting::max_memory_usage]))
        parallel_parsing = false;
    if (exceeds_memory_limit(settings[Setting::max_memory_usage_for_user]))
        parallel_parsing = false;

    if (format_settings.connection_handling)
        parallel_parsing = false;

    if (parallel_parsing)
    {
        const auto & non_trivial_prefix_and_suffix_checker = creators.non_trivial_prefix_and_suffix_checker;
        /// Disable parallel parsing for input formats with non-trivial readPrefix() and readSuffix().
        if (non_trivial_prefix_and_suffix_checker && non_trivial_prefix_and_suffix_checker(buf))
            parallel_parsing = false;
    }

    // Create the InputFormat in one of a few ways.

    InputFormatPtr format;
    // 1. Try parallel processing first
    if (parallel_parsing)
    {
        const auto & input_getter = creators.input_creator;

        /// Const reference is copied to lambda.
        auto parser_creator = [input_getter, format_sample, row_input_format_params, format_settings]
            (ReadBuffer & input) -> InputFormatPtr
            { return input_getter(input, format_sample, row_input_format_params, format_settings); };

        /// TODO: Try using parser_shared_resources->parsing_runner instead of creating a ThreadPool in
        ///       ParallelParsingInputFormat.
        ParallelParsingInputFormat::Params params{
            buf,
            format_sample,
            parser_creator,
            creators.file_segmentation_engine_creator,
            name,
            format_settings,
            max_parsing_threads,
            settings[Setting::min_chunk_bytes_for_parallel_parsing],
            max_block_size,
            context->getApplicationType() == Context::ApplicationType::SERVER};

        format = std::make_shared<ParallelParsingInputFormat>(params);
        /// Forwarded to every per-segment parser.
        if (format_filter_info && format_filter_info->column_mapper)
            format->setColumnMapper(format_filter_info->column_mapper);
    }
    // 2. Prefer to use metadata-aware creator if we have object metadata
    else if (creators.random_access_input_creator_with_metadata
        && object_with_metadata.has_value())
    {
        format = creators.random_access_input_creator_with_metadata(
            buf, format_sample, format_settings, context->getReadSettings(), is_remote_fs,
            parser_shared_resources, format_filter_info, object_with_metadata, context);
    }
    // 3. Use the normal random access creator for formats that need to jump around in the file
    else if (creators.random_access_input_creator)
    {
        format = creators.random_access_input_creator(
            buf, format_sample, format_settings, context->getReadSettings(), is_remote_fs,
            parser_shared_resources, format_filter_info);
    }
    // 4. Use the normal creator for sequential reading
    else
    {
        format = creators.input_creator(buf, format_sample, row_input_format_params, format_settings);
        if (format_filter_info && format_filter_info->column_mapper)
            format->setColumnMapper(format_filter_info->column_mapper);
    }

    if (detect_utf_bom)
        format->setNeedUTFBOMDetection(true, format_settings.utf_replace_invalid_sequences);

    if (owned_buf)
        format->addBuffer(std::move(owned_buf));
    if (!settings[Setting::input_format_record_errors_file_path].toString().empty())
    {
        if (parallel_parsing)
            format->setErrorsLogger(std::make_shared<ParallelInputFormatErrorsLogger>(context));
        else
            format->setErrorsLogger(std::make_shared<InputFormatErrorsLogger>(context));
    }


    /// It's a kludge. Because I cannot remove context from values format.
    /// (Not needed in the parallel_parsing case above because VALUES format doesn't support it.)
    if (auto * values = typeid_cast<ValuesBlockInputFormat *>(format.get()))
        values->setContext(context);

    if (header_to_parse)
        format = std::make_shared<AggregateFunctionStatesFromValuesInputFormat>(
            std::make_shared<const Block>(sample), &buf, std::move(format), format_settings.aggregate_function_input_format);

    format->setSupportsResetParser(creators.supports_reset_parser && !parallel_parsing);
    return format;
}

InputFormatPtr FormatFactory::getInput(
    const String & name,
    ReadBuffer & buf,
    const Block & sample,
    const ContextPtr & context,
    UInt64 max_block_size,
    const std::optional<FormatSettings> & format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    FormatFilterInfoPtr format_filter_info,
    bool is_remote_fs,
    CompressionMethod compression,
    bool need_only_count,
    const std::optional<UInt64> & max_block_size_bytes,
    const std::optional<UInt64> & min_block_size_rows,
    const std::optional<UInt64> & min_block_size_bytes) const
{
    return getInputImpl(name, buf, sample, context, max_block_size, std::nullopt,
                       format_settings, parser_shared_resources, format_filter_info,
                       is_remote_fs, compression, need_only_count,
                       max_block_size_bytes, min_block_size_rows, min_block_size_bytes);
}

// Overload with metadata
InputFormatPtr FormatFactory::getInputWithMetadata(
    const String & name,
    ReadBuffer & buf,
    const Block & sample,
    const ContextPtr & context,
    UInt64 max_block_size,
    const std::optional<RelativePathWithMetadata> & object_with_metadata,
    const std::optional<FormatSettings> & format_settings,
    FormatParserSharedResourcesPtr parser_shared_resources,
    FormatFilterInfoPtr format_filter_info,
    bool is_remote_fs,
    CompressionMethod compression,
    bool need_only_count,
    const std::optional<UInt64> & max_block_size_bytes,
    const std::optional<UInt64> & min_block_size_rows,
    const std::optional<UInt64> & min_block_size_bytes) const
{
    chassert(object_with_metadata.has_value());
    return getInputImpl(name, buf, sample, context, max_block_size, object_with_metadata,
                       format_settings, parser_shared_resources, format_filter_info,
                       is_remote_fs, compression, need_only_count,
                       max_block_size_bytes, min_block_size_rows, min_block_size_bytes);
}

std::unique_ptr<ReadBuffer> FormatFactory::wrapReadBufferIfNeeded(
    ReadBuffer & buf,
    CompressionMethod compression,
    const Creators & creators,
    const FormatSettings & format_settings,
    const Settings & settings,
    bool is_remote_fs,
    const FormatParserSharedResourcesPtr & parser_shared_resources) const
{
    std::unique_ptr<ReadBuffer> res;

    size_t max_download_threads = parser_shared_resources->getIOThreadsPerReader();
    bool parallel_read = is_remote_fs && max_download_threads > 1 && format_settings.seekable_read && isBufferWithFileSize(buf);
    if (creators.random_access_input_creator)
        parallel_read &= compression != CompressionMethod::None;
    size_t file_size = 0;

    if (parallel_read)
    {
        try
        {
            /// Use the non-throwing variant: an unknown file size (e.g. a chunked HTTP response
            /// without a Content-Length header) is an expected situation here, not an error,
            /// and every constructed exception is counted in `system.errors`.
            std::optional<size_t> maybe_file_size = tryGetFileSizeFromReadBuffer(buf);
            if (!maybe_file_size.has_value())
                LOG_TRACE(getLogger("FormatFactory"), "Not using ParallelReadBuffer because the file size is unknown");
            parallel_read = maybe_file_size.has_value() && *maybe_file_size / 2 >= settings[Setting::max_download_buffer_size];
            if (parallel_read)
                file_size = *maybe_file_size;
        }
        catch (const Poco::Exception & e)
        {
            parallel_read = false;
            LOG_TRACE(
                getLogger("FormatFactory"),
                "Failed to setup ParallelReadBuffer because of an exception: {}. Falling back to the single-threaded buffer",
                e.displayText());
        }
    }

    if (parallel_read)
    {
        LOG_TRACE(
            getLogger("FormatFactory"),
            "Using ParallelReadBuffer with {} workers with chunks of {} bytes",
            max_download_threads,
            settings[Setting::max_download_buffer_size].value);

        /// TODO: Consider using parser_shared_resources->io_runner instead of threadPoolCallbackRunnerUnsafe.
        res = wrapInParallelReadBufferIfSupported(
            buf,
            threadPoolCallbackRunnerUnsafe<void>(getIOThreadPool().get(), ThreadName::PARALLEL_READ),
            max_download_threads,
            settings[Setting::max_download_buffer_size],
            file_size);
    }

    if (compression != CompressionMethod::None)
    {
        if (!res)
            res = wrapReadBufferReference(buf);
        res = wrapReadBufferWithCompressionMethod(
            std::move(res),
            compression,
            static_cast<int>(settings[Setting::zstd_window_log_max]),
            settings[Setting::snappy_mode]);
    }

    return res;
}

static void addExistingProgressToOutputFormat(OutputFormatPtr format, const ContextPtr & context)
{
    auto element_id = context->getProcessListElementSafe();
    if (element_id)
    {
        /// While preparing the query there might have been progress (for example in subscalar subqueries) so add it here
        auto current_progress = element_id->getProgressIn();
        Progress read_progress{current_progress.read_rows, current_progress.read_bytes, current_progress.total_rows_to_read};
        if (!read_progress.empty())
            format->setProgress(std::move(read_progress));

        /// Update the start of the statistics to use the start of the query, and not the creation of the format class
        format->setStartTime(element_id->getQueryCPUStartTime(), true);
    }
}

OutputFormatPtr FormatFactory::getOutputFormatParallelIfPossible(
    const String & name,
    WriteBuffer & buf,
    const Block & sample,
    const ContextPtr & context,
    const std::optional<FormatSettings> & _format_settings,
    FormatFilterInfoPtr format_filter_info) const
{
    const auto & creators = getCreators(name);
    const auto & output_getter = creators.output_creator;
    if (!output_getter && !creators.output_creator_with_encoding_runner)
        throw Exception(ErrorCodes::FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT, "Format {} is not suitable for output", name);

    auto format_settings = _format_settings ? *_format_settings : getFormatSettings(context);
    const Settings & settings = context->getSettingsRef();

    if (output_getter && settings[Setting::output_format_parallel_formatting] && creators.supports_parallel_formatting
        && !settings[Setting::output_format_json_array_of_rows])
    {
        auto formatter_creator = [output_getter, sample, format_settings, format_filter_info] (WriteBuffer & output) -> OutputFormatPtr
        {
            return output_getter(output, sample, format_settings, format_filter_info);
        };

        ParallelFormattingOutputFormat::Params builder{buf, std::make_shared<const Block>(sample), formatter_creator, settings[Setting::max_threads]};

        if (context->hasQueryContext() && settings[Setting::log_queries])
            context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Format, name);

        auto format = std::make_shared<ParallelFormattingOutputFormat>(builder);
        if (format_settings.write_utf8_bom && creators.is_tty_friendly && creators.supports_utf8_bom)
            format->setWriteBOM();
        addExistingProgressToOutputFormat(format, context);
        return format;
    }

    return getOutputFormat(name, buf, sample, context, format_settings, format_filter_info);
}


OutputFormatPtr FormatFactory::getOutputFormat(
    const String & name,
    WriteBuffer & buf,
    const Block & sample,
    const ContextPtr & context,
    const std::optional<FormatSettings> & _format_settings,
    FormatFilterInfoPtr format_filter_info) const
{
    const auto & creators = getCreators(name);
    if (!creators.output_creator && !creators.output_creator_with_encoding_runner)
        throw Exception(ErrorCodes::FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT, "Format {} is not suitable for output", name);

    if (context->hasQueryContext() && context->getSettingsRef()[Setting::log_queries])
        context->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Format, name);

    auto format_settings = _format_settings ? *_format_settings : getFormatSettings(context);
    format_settings.max_threads = context->getSettingsRef()[Setting::max_threads];

    OutputFormatPtr format;
    if (creators.output_creator_with_encoding_runner)
    {
        /// All the output formats of a query share one runner.
        auto encoding_runner = context->hasQueryContext()
            ? context->getFormatEncodingRunner()
            : std::make_shared<FormatEncodingRunner>(context->getSettingsRef());
        format = creators.output_creator_with_encoding_runner(buf, sample, format_settings, format_filter_info, std::move(encoding_runner));
    }
    else
        format = creators.output_creator(buf, sample, format_settings, format_filter_info);

    if (format_settings.write_utf8_bom && creators.is_tty_friendly && creators.supports_utf8_bom)
        format->setWriteBOM();

    /// It's a kludge. Because I cannot remove context from MySQL format.
    if (auto * mysql = typeid_cast<MySQLOutputFormat *>(format.get()))
        mysql->setContext(context);

    addExistingProgressToOutputFormat(format, context);

    format->setProgressWriteFrequencyMicroseconds(context->getSettingsRef()[Setting::interactive_delay]);

    return format;
}

OutputFormatPtr FormatFactory::getDefaultJSONEachRowOutputFormat(WriteBuffer & buf, const Block & sample) const
{
    const auto & output_getter = getCreators("JSONEachRow").output_creator;
    chassert(output_getter);
    return output_getter(buf, sample, {}, {});
}

String FormatFactory::getContentType(const String & name, const std::optional<FormatSettings> & settings) const
{
    return getCreators(name).content_type(settings);
}

class UTFConvertingSchemaReader : public ISchemaReader
{
public:
    UTFConvertingSchemaReader(std::unique_ptr<UTFConvertingReadBuffer> owned_buf_, SchemaReaderPtr schema_reader_)
        : ISchemaReader(*owned_buf_)
        , owned_buf(std::move(owned_buf_))
        , schema_reader(schema_reader_)
    {
    }

    NamesAndTypesList readSchema() override
    {
        return schema_reader->readSchema();
    }

    std::optional<size_t> readNumberOrRows() override
    {
        return schema_reader->readNumberOrRows();
    }

    [[nodiscard]] bool hasStrictOrderOfColumns() const override
    {
        return schema_reader->hasStrictOrderOfColumns();
    }

    [[nodiscard]] bool needContext() const override
    {
        return schema_reader->needContext();
    }

    void setContext(const ContextPtr & context_) override
    {
        schema_reader->setContext(context_);
    }

    void setMaxRowsAndBytesToRead(size_t max_rows, size_t max_bytes) override
    {
        schema_reader->setMaxRowsAndBytesToRead(max_rows, max_bytes);
    }

    [[nodiscard]] size_t getNumRowsRead() const override
    {
        return schema_reader->getNumRowsRead();
    }

    [[nodiscard]] size_t getNumBytesRead() const override
    {
        return schema_reader->getNumBytesRead();
    }

    void transformTypesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override
    {
        schema_reader->transformTypesIfNeeded(type, new_type);
    }

    void transformTypesFromDifferentFilesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override
    {
        schema_reader->transformTypesFromDifferentFilesIfNeeded(type, new_type);
    }

    /// The properties of the format are the properties of the wrapped reader.
    [[nodiscard]] bool hasExactTypesFromData() const override { return schema_reader->hasExactTypesFromData(); }
    [[nodiscard]] bool validatesDeclaredTypesByName() const override { return schema_reader->validatesDeclaredTypesByName(); }
    [[nodiscard]] UnorderedMapWithMemoryTracking<String, String> getDeclaredTypeNames() const override { return schema_reader->getDeclaredTypeNames(); }
    [[nodiscard]] bool schemaDescribesParsedData() const override { return schema_reader->schemaDescribesParsedData(); }
    [[nodiscard]] bool allowVariableNumberOfColumns() const override { return schema_reader->allowVariableNumberOfColumns(); }
    [[nodiscard]] bool allowsFewerColumnsThanExpected() const override { return schema_reader->allowsFewerColumnsThanExpected(); }
    [[nodiscard]] bool readsTypedJSONValueTokens() const override { return schema_reader->readsTypedJSONValueTokens(); }
    [[nodiscard]] bool readsStringValuesAsWholeText() const override { return schema_reader->readsStringValuesAsWholeText(); }
    [[nodiscard]] bool readsQuotedStringsIntoNestedColumnsAsWholeText() const override { return schema_reader->readsQuotedStringsIntoNestedColumnsAsWholeText(); }
    [[nodiscard]] bool importsNestedJSONObjects() const override { return schema_reader->importsNestedJSONObjects(); }
    [[nodiscard]] bool readsAnyValueIntoStringColumn() const override { return schema_reader->readsAnyValueIntoStringColumn(); }
    [[nodiscard]] bool readsQuotedTextValues() const override { return schema_reader->readsQuotedTextValues(); }
    [[nodiscard]] bool mapsColumnsByName() const override { return schema_reader->mapsColumnsByName(); }
    [[nodiscard]] bool honorsColumnNameMatchingMode() const override { return schema_reader->honorsColumnNameMatchingMode(); }
    [[nodiscard]] bool usesCaseInsensitiveColumnMatching() const override { return schema_reader->usesCaseInsensitiveColumnMatching(); }
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override { return schema_reader->readsNumericValueIntoIPv4Column(); }
    [[nodiscard]] bool castsStringSourceColumns() const override { return schema_reader->castsStringSourceColumns(); }
    [[nodiscard]] bool readsNumericValueIntoBoolColumn() const override { return schema_reader->readsNumericValueIntoBoolColumn(); }
    [[nodiscard]] BoolValueIntoNumericColumn readsBoolValueIntoNumericColumn() const override { return schema_reader->readsBoolValueIntoNumericColumn(); }
    [[nodiscard]] bool storesTypedNumericValues() const override { return schema_reader->storesTypedNumericValues(); }
    [[nodiscard]] bool readsLogicalDateTimeValuesAsNumbers() const override { return schema_reader->readsLogicalDateTimeValuesAsNumbers(); }
    [[nodiscard]] bool readsLogicalDateTimeValuesIntoAnyIntegerOrDecimal() const override { return schema_reader->readsLogicalDateTimeValuesIntoAnyIntegerOrDecimal(); }
    [[nodiscard]] bool alwaysSkipsUnknownFields() const override { return schema_reader->alwaysSkipsUnknownFields(); }
    [[nodiscard]] bool allowsMissingNamedColumns() const override { return schema_reader->allowsMissingNamedColumns(); }
    [[nodiscard]] bool readRowsAheadToDetectHeaderAndFoundNone() const override { return schema_reader->readRowsAheadToDetectHeaderAndFoundNone(); }
    [[nodiscard]] bool validatesSchemaAsMetadataByExactName() const override { return schema_reader->validatesSchemaAsMetadataByExactName(); }
    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return schema_reader->needSchemaInferenceHintsApplied(); }
    [[nodiscard]] bool headerDetectionAgreesWithParser(const Names & expected_names) const override
    {
        return schema_reader->headerDetectionAgreesWithParser(expected_names);
    }

    void setColumnMapper(const ColumnMapperPtr & column_mapper) override { schema_reader->setColumnMapper(column_mapper); }

    [[nodiscard]] const ISchemaReader & getUnderlyingSchemaReader() const override { return schema_reader->getUnderlyingSchemaReader(); }

private:
    std::unique_ptr<UTFConvertingReadBuffer> owned_buf;
    SchemaReaderPtr schema_reader;
};

SchemaReaderPtr FormatFactory::getSchemaReader(
    const String & name,
    ReadBuffer & buf,
    const ContextPtr & context,
    const std::optional<FormatSettings> & _format_settings) const
{
    const auto & creators = getCreators(name);
    const auto & schema_reader_creator = creators.schema_reader_creator;
    if (!schema_reader_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} doesn't support schema inference.", name);

    auto format_settings = _format_settings ? *_format_settings : getFormatSettings(context);

    if (creators.is_text_input && format_settings.detect_utf_bom)
    {
        auto owned_buf = std::make_unique<UTFConvertingReadBuffer>(buf, format_settings.utf_replace_invalid_sequences);
        auto schema_reader = schema_reader_creator(*owned_buf, format_settings);
        if (schema_reader->needContext())
            schema_reader->setContext(context);
        return std::make_shared<UTFConvertingSchemaReader>(std::move(owned_buf), schema_reader);
    }

    auto schema_reader = schema_reader_creator(buf, format_settings);
    if (schema_reader->needContext())
        schema_reader->setContext(context);
    return schema_reader;
}

ExternalSchemaReaderPtr FormatFactory::getExternalSchemaReader(
    const String & name,
    const ContextPtr & context,
    const std::optional<FormatSettings> & _format_settings) const
{
    const auto & external_schema_reader_creator = getCreators(name).external_schema_reader_creator;
    if (!external_schema_reader_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} doesn't support schema inference.", name);

    auto format_settings = _format_settings ? *_format_settings : getFormatSettings(context);
    return external_schema_reader_creator(format_settings);
}

void FormatFactory::registerInputFormat(const String & name, InputCreator input_creator, bool supports_reset_parser)
{
    chassert(input_creator);
    auto & creators = getOrCreateCreators(name);
    if (creators.input_creator || creators.random_access_input_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Input format {} is already registered", name);
    creators.input_creator = std::move(input_creator);
    creators.supports_reset_parser = supports_reset_parser;
    registerFileExtension(name, name);
    KnownFormatNames::instance().add(name, /* case_insensitive = */ true);
}

void FormatFactory::registerSplitter(const String & format, BucketSplitterCreator splitter)
{
    chassert(splitter);
    auto & creators = getOrCreateCreators(format);
    if (creators.bucket_splitter_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Bucket splitter for format {} is already registered", format);
    creators.bucket_splitter_creator = std::move(splitter);
}

BucketSplitter FormatFactory::getSplitter(const String & format)
{
    /// Only `Parquet` registers a splitter. Calling an empty creator throws `std::bad_function_call`.
    const auto & splitter_creator = getCreators(format).bucket_splitter_creator;
    if (!splitter_creator)
        return {};
    return splitter_creator();
}

bool FormatFactory::checkIfFormatHasSplitter(const String & format) const
{
    auto it = dict.find(boost::to_lower_copy(format));
    return it != dict.end() && it->second.bucket_splitter_creator;
}

void FormatFactory::registerRandomAccessInputFormat(const String & name, RandomAccessInputCreator input_creator, bool supports_reset_parser)
{
    chassert(input_creator);
    auto & creators = getOrCreateCreators(name);
    if (creators.input_creator || creators.random_access_input_creator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Input format {} is already registered", name);
    creators.random_access_input_creator = std::move(input_creator);
    creators.supports_reset_parser = supports_reset_parser;
    registerFileExtension(name, name);
    KnownFormatNames::instance().add(name, /* case_insensitive = */ true);
}

void FormatFactory::registerRandomAccessInputFormatWithMetadata(const String & name, RandomAccessInputCreatorWithMetadata input_creator)
{
    chassert(input_creator);
    auto & creators = getOrCreateCreators(name);
    if (creators.input_creator || creators.random_access_input_creator_with_metadata)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Input format {} is already registered", name);
    creators.random_access_input_creator_with_metadata = std::move(input_creator);
    registerFileExtension(name, name);
    KnownFormatNames::instance().add(name, /* case_insensitive = */ true);
}

void FormatFactory::registerNonTrivialPrefixAndSuffixChecker(const String & name, NonTrivialPrefixAndSuffixChecker non_trivial_prefix_and_suffix_checker)
{
    auto & target = getOrCreateCreators(name).non_trivial_prefix_and_suffix_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Non trivial prefix and suffix checker {} is already registered", name);
    target = std::move(non_trivial_prefix_and_suffix_checker);
}

void FormatFactory::registerAppendSupportChecker(const String & name, AppendSupportChecker append_support_checker)
{
    auto & target = getOrCreateCreators(name).append_support_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Suffix checker {} is already registered", name);
    target = std::move(append_support_checker);
}

void FormatFactory::markFormatHasNoAppendSupport(const String & name)
{
    registerAppendSupportChecker(name, [](const FormatSettings &){ return false; });
}

bool FormatFactory::checkIfFormatSupportAppend(const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_)
{
    auto format_settings = format_settings_ ? *format_settings_ : getFormatSettings(context);
    const auto & append_support_checker = getCreators(name).append_support_checker;
    /// By default we consider that format supports append
    return !append_support_checker || append_support_checker(format_settings);
}

void FormatFactory::registerOutputFormat(const String & name, OutputCreator output_creator)
{
    auto & target = getOrCreateCreators(name).output_creator;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Output format {} is already registered", name);
    target = std::move(output_creator);
    registerFileExtension(name, name);
    KnownFormatNames::instance().add(name, /* case_insensitive = */ true);
}

void FormatFactory::registerOutputFormatWithEncodingRunner(const String & name, OutputCreatorWithEncodingRunner output_creator)
{
    auto & creators = getOrCreateCreators(name);
    if (creators.output_creator || creators.output_creator_with_encoding_runner)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Output format {} is already registered", name);
    creators.output_creator_with_encoding_runner = std::move(output_creator);
    registerFileExtension(name, name);
    KnownFormatNames::instance().add(name, /* case_insensitive = */ true);
}

void FormatFactory::setDocumentation(const String & name, Documentation documentation)
{
    /// Attach documentation only to a format that is actually registered in this build.
    /// Many formats depend on optional libraries (`Avro`, `Arrow`, `Parquet`, ...) and are
    /// absent from some builds (for example, the fast-test build). We must not create a phantom
    /// entry for such a format: it would make the format appear "known but not usable" (turning
    /// an `UNKNOWN_FORMAT` error into `FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT`) and would pollute
    /// `system.formats` with rows for formats that this build cannot read or write.
    auto it = dict.find(boost::to_lower_copy(name));
    if (it == dict.end())
        return;
    it->second.documentation = std::move(documentation);
}

void FormatFactory::registerFileExtension(const String & extension, const String & format_name, bool used_for_format_inference)
{
    const auto lowercased_extension = boost::to_lower_copy(extension);
    if (used_for_format_inference)
        file_extension_formats[lowercased_extension] = format_name;
    format_file_extensions[boost::to_lower_copy(format_name)].insert(lowercased_extension);
}

void FormatFactory::registerFormatAlias(const String & alias, const String & format_name)
{
    const auto lowercased_alias = boost::to_lower_copy(alias);
    const auto lowercased_format_name = boost::to_lower_copy(format_name);
    format_aliases[lowercased_alias] = lowercased_format_name;
    format_alias_groups[lowercased_format_name].insert(lowercased_alias);
}

VectorWithMemoryTracking<String> FormatFactory::getFileExtensionsForFormat(const String & format_name) const
{
    const auto lowercased_format_name = boost::to_lower_copy(format_name);

    /// Interchangeable spellings of the same format (`JSONLines` for `JSONEachRow`, `TSV` for
    /// `TabSeparated`) are registered as independent formats: each spelling carries its own name
    /// as a file extension, and the shared extensions are registered only for the canonical
    /// spelling. A hive lake written as `JSONLines` is a lake of `.jsonlines` files and has to be
    /// readable as `JSONEachRow` and the other way round, so collect the whole group of spellings.
    const auto spellings_of = [&](const String & name)
    {
        String canonical = name;
        if (const auto it = format_aliases.find(name); it != format_aliases.end())
            canonical = it->second;

        VectorWithMemoryTracking<String> spellings{canonical};
        if (const auto it = format_alias_groups.find(canonical); it != format_alias_groups.end())
            spellings.insert(spellings.end(), it->second.begin(), it->second.end());
        return spellings;
    };

    VectorWithMemoryTracking<String> format_names = spellings_of(lowercased_format_name);

    /// A format registered via registerWithNamesAndTypes reads the files of its base format:
    /// e.g. a lake of `.csv` files with a header row is read with the `CSVWithNames` format.
    /// The `WithNames` flavours are spelled with the same aliases as the base format, and each
    /// of them is a format of its own as well: `TSVWithNames` writes `.tsvwithnames` files.
    for (const std::string_view suffix : {"withnamesandtypes", "withnames"})
    {
        if (lowercased_format_name.ends_with(suffix))
        {
            for (const auto & spelling : spellings_of(lowercased_format_name.substr(0, lowercased_format_name.size() - suffix.size())))
            {
                format_names.push_back(spelling);
                format_names.push_back(spelling + String(suffix));
            }
            break;
        }
    }

    /// The format name itself is registered as a file extension for every input and output
    /// format, so the lowercased format name always ends up in the result.
    SetWithMemoryTracking<String> extensions{lowercased_format_name};
    for (const auto & name : format_names)
    {
        if (const auto it = format_file_extensions.find(name); it != format_file_extensions.end())
            extensions.insert(it->second.begin(), it->second.end());
    }

    return {extensions.begin(), extensions.end()};
}

std::optional<String> FormatFactory::tryGetFormatFromFileName(String file_name)
{
    if (file_name == "stdin")
        return tryGetFormatFromFileDescriptor(STDIN_FILENO);

    CompressionMethod compression_method = chooseCompressionMethod(file_name, "");
    if (CompressionMethod::None != compression_method)
    {
        auto pos = file_name.find_last_of('.');
        if (pos != String::npos)
            file_name = file_name.substr(0, pos);
    }

    auto pos = file_name.find_last_of('.');
    if (pos == String::npos)
        return std::nullopt;

    String file_extension = file_name.substr(pos + 1, String::npos);
    boost::algorithm::to_lower(file_extension);
    auto it = file_extension_formats.find(file_extension);
    if (it == file_extension_formats.end())
        return std::nullopt;

    return it->second;
}

String FormatFactory::getFormatFromFileName(String file_name)
{
    if (auto format = tryGetFormatFromFileName(file_name))
        return *format;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot determine the format of the file {} by it's extension", file_name);
}

std::optional<String> FormatFactory::tryGetFormatFromFileDescriptor(int fd)
{
    std::optional<String> file_name = tryGetFileNameFromFileDescriptor(fd);

    if (file_name)
        return tryGetFormatFromFileName(*file_name);

    return std::nullopt;
}

String FormatFactory::getFormatFromFileDescriptor(int fd)
{
    if (auto format = tryGetFormatFromFileDescriptor(fd))
        return *format;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot determine the format of the data by the file descriptor {}", fd);
}


void FormatFactory::registerFileSegmentationEngine(const String & name, FileSegmentationEngine file_segmentation_engine)
{
    auto & target = getOrCreateCreators(name).file_segmentation_engine_creator;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: File segmentation engine {} is already registered", name);
    auto creator = [file_segmentation_engine](const FormatSettings &)
    {
        return file_segmentation_engine;
    };
    target = std::move(creator);
}

void FormatFactory::registerFileSegmentationEngineCreator(const String & name, FileSegmentationEngineCreator file_segmentation_engine_creator)
{
    auto & target = getOrCreateCreators(name).file_segmentation_engine_creator;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: File segmentation engine creator {} is already registered", name);
    target = std::move(file_segmentation_engine_creator);
}

void FormatFactory::registerSchemaReader(const String & name, SchemaReaderCreator schema_reader_creator)
{
    auto & target = getOrCreateCreators(name).schema_reader_creator;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Schema reader {} is already registered", name);
    target = std::move(schema_reader_creator);
}

void FormatFactory::registerExternalSchemaReader(const String & name, ExternalSchemaReaderCreator external_schema_reader_creator)
{
    auto & target = getOrCreateCreators(name).external_schema_reader_creator;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Schema reader {} is already registered", name);
    target = std::move(external_schema_reader_creator);
}

void FormatFactory::markOutputFormatSupportsParallelFormatting(const String & name)
{
    auto & target = getOrCreateCreators(name).supports_parallel_formatting;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Output format {} is already marked as supporting parallel formatting", name);
    target = true;
}


void FormatFactory::markFormatSupportsSubsetOfColumns(const String & name)
{
    auto & target = getOrCreateCreators(name).subset_of_columns_support_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as supporting subset of columns", name);
    target = [](const FormatSettings &){ return true; };
}

void FormatFactory::registerSubsetOfColumnsSupportChecker(const String & name, SubsetOfColumnsSupportChecker subset_of_columns_support_checker)
{
    auto & target = getOrCreateCreators(name).subset_of_columns_support_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as supporting subset of columns", name);
    target = std::move(subset_of_columns_support_checker);
}

void FormatFactory::markInputFormatIsText(const String & name)
{
    auto & target = getOrCreateCreators(name).is_text_input;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Input format {} is already marked as text", name);
    target = true;
}

bool FormatFactory::checkIfInputFormatIsText(const String & name) const
{
    return getCreators(name).is_text_input;
}

void FormatFactory::markOutputFormatPrefersLargeBlocks(const String & name)
{
    auto & target = getOrCreateCreators(name).prefers_large_blocks;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as preferring large blocks", name);
    target = true;
}

void FormatFactory::markOutputFormatWritesProgress(const String & name)
{
    auto & target = getOrCreateCreators(name).writes_progress;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as writing progress", name);
    target = true;
}

void FormatFactory::markOutputFormatNotTTYFriendly(const String & name)
{
    auto & target = getOrCreateCreators(name).is_tty_friendly;
    if (!target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as non-TTY-friendly", name);
    target = false;
}

void FormatFactory::markOutputFormatDoesNotSupportUTF8BOM(const String & name)
{
    auto & target = getOrCreateCreators(name).supports_utf8_bom;
    if (!target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as not supporting UTF-8 BOM", name);
    target = false;
}

void FormatFactory::markOutputFormatMayProduceRawBytes(const String & name)
{
    auto & target = getOrCreateCreators(name).may_produce_raw_bytes;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Format {} is already marked as producing raw bytes", name);
    target = true;
}

void FormatFactory::registerOutputFormatMayProduceRawBytesChecker(const String & name, MayProduceRawBytesChecker checker)
{
    auto & target = getOrCreateCreators(name).may_produce_raw_bytes_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Raw bytes checker for format {} is already registered", name);
    target = std::move(checker);
}

void FormatFactory::setContentType(const String & name, const String & content_type)
{
    getOrCreateCreators(name).content_type = [=](const std::optional<FormatSettings> &){ return content_type; };
}

void FormatFactory::setContentType(const String & name, ContentTypeGetter content_type)
{
    getOrCreateCreators(name).content_type = std::move(content_type);
}

bool FormatFactory::checkIfFormatSupportsSubsetOfColumns(const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    const auto & target = getCreators(name);
    auto format_settings = format_settings_ ? *format_settings_ : getFormatSettings(context);
    return target.subset_of_columns_support_checker && target.subset_of_columns_support_checker(format_settings);
}

bool FormatFactory::checkIfFormatIsRandomAccessInput(
    const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    const bool seekable_read
        = format_settings_ ? format_settings_->seekable_read : context->getSettingsRef()[Setting::input_format_allow_seeks];
    if (!seekable_read)
        return false;

    const auto & target = getCreators(name);
    return target.random_access_input_creator || target.random_access_input_creator_with_metadata;
}

void FormatFactory::registerPrewhereSupportChecker(const String & name, PrewhereSupportChecker prewhere_support_checker)
{
    auto & target = getOrCreateCreators(name).prewhere_support_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Prewhere support checker for format {} is already registered", name);
    target = std::move(prewhere_support_checker);
}

bool FormatFactory::checkIfFormatSupportsPrewhere(const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    const auto & target = getCreators(name);
    auto format_settings = format_settings_ ? *format_settings_ : getFormatSettings(context);
    return target.prewhere_support_checker && target.prewhere_support_checker(format_settings);
}

void FormatFactory::registerNumRowsDependOnColumnNamesChecker(const String & name, NumRowsDependOnColumnNamesChecker checker)
{
    auto & target = getOrCreateCreators(name).num_rows_depend_on_column_names_checker;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: Number of rows checker for format {} is already registered", name);
    target = std::move(checker);
}

bool FormatFactory::checkIfFormatNumRowsDependOnColumnNames(const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    const auto & checker = getCreators(name).num_rows_depend_on_column_names_checker;
    if (!checker)
        return false;

    auto format_settings = format_settings_ ? *format_settings_ : getFormatSettings(context);
    return checker(format_settings);
}

void FormatFactory::registerAdditionalInfoForSchemaCacheGetter(
    const String & name, AdditionalInfoForSchemaCacheGetter additional_info_for_schema_cache_getter)
{
    auto & target = getOrCreateCreators(name).additional_info_for_schema_cache_getter;
    if (target)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FormatFactory: additional info for schema cache getter {} is already registered", name);
    target = std::move(additional_info_for_schema_cache_getter);
}

String FormatFactory::getAdditionalInfoForSchemaCache(const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_)
{
    const auto & creators = getCreators(name);
    const auto & additional_info_getter = creators.additional_info_for_schema_cache_getter;
    auto format_settings = format_settings_ ? *format_settings_ : getFormatSettings(context);
    String result = additional_info_getter ? additional_info_getter(format_settings) : "";

    if (creators.is_text_input)
    {
        if (!format_settings.detect_utf_bom)
        {
            if (!result.empty())
                result += ", ";
            result += "detect_utf_bom=false";
        }
        if (!format_settings.utf_replace_invalid_sequences)
        {
            if (!result.empty())
                result += ", ";
            result += "utf_replace_invalid_sequences=false";
        }
    }

    return result;
}

bool FormatFactory::isInputFormat(const String & name) const
{
    auto it = dict.find(boost::to_lower_copy(name));
    return it != dict.end() && (it->second.input_creator || it->second.random_access_input_creator || it->second.random_access_input_creator_with_metadata);
}

bool FormatFactory::isOutputFormat(const String & name) const
{
    auto it = dict.find(boost::to_lower_copy(name));
    return it != dict.end() && (it->second.output_creator || it->second.output_creator_with_encoding_runner);
}

bool FormatFactory::checkIfFormatHasSchemaReader(const String & name) const
{
    const auto & target = getCreators(name);
    return bool(target.schema_reader_creator);
}

bool FormatFactory::checkIfFormatHasExternalSchemaReader(const String & name) const
{
    const auto & target = getCreators(name);
    return bool(target.external_schema_reader_creator);
}

bool FormatFactory::checkIfFormatHasAnySchemaReader(const String & name) const
{
    return checkIfFormatHasSchemaReader(name) || checkIfFormatHasExternalSchemaReader(name);
}

bool FormatFactory::checkIfOutputFormatPrefersLargeBlocks(const String & name) const
{
    const auto & target = getCreators(name);
    return target.prefers_large_blocks;
}

bool FormatFactory::checkIfOutputFormatWritesProgress(const String & name) const
{
    const auto & target = getCreators(name);
    return target.writes_progress;
}

bool FormatFactory::checkIfOutputFormatIsTTYFriendly(const String & name) const
{
    const auto & target = getCreators(name);
    return target.is_tty_friendly;
}

bool FormatFactory::checkIfOutputFormatIsText(const String & name) const
{
    const auto & target = getCreators(name);
    return target.is_tty_friendly && target.supports_utf8_bom;
}

bool FormatFactory::checkIfOutputFormatMayProduceRawBytes(const String & name, const FormatSettings & settings, const Block & header) const
{
    const auto & target = getCreators(name);
    if (target.may_produce_raw_bytes)
        return true;
    return target.may_produce_raw_bytes_checker && target.may_produce_raw_bytes_checker(settings, header);
}

bool FormatFactory::checkParallelizeOutputAfterReading(
    const String & name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    auto format_name = boost::to_lower_copy(name);
    const auto & settings = context->getSettingsRef();
    if (format_name == "parquet"
        && (format_settings_ ? format_settings_->parquet.preserve_order : settings[Setting::input_format_parquet_preserve_order]))
        return false;
    if (format_name == "vortex"
        && (format_settings_ ? format_settings_->vortex.preserve_order : settings[Setting::input_format_vortex_preserve_order]))
        return false;

    return true;
}

bool FormatFactory::checkParallelizeOutputAfterReadingForAnyFormat(
    const ContextPtr & context, const std::optional<FormatSettings> & format_settings_) const
{
    return checkParallelizeOutputAfterReading("Parquet", context, format_settings_)
        && checkParallelizeOutputAfterReading("Vortex", context, format_settings_);
}

void FormatFactory::checkFormatName(const String & name) const
{
    auto it = dict.find(boost::to_lower_copy(name));
    if (it == dict.end())
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown format {}", name);
}

VectorWithMemoryTracking<String> FormatFactory::getAllInputFormats() const
{
    VectorWithMemoryTracking<String> input_formats;
    for (const auto & [format_name, creators] : dict)
    {
        if (creators.input_creator || creators.random_access_input_creator || creators.random_access_input_creator_with_metadata)
            input_formats.push_back(format_name);
    }

    return input_formats;
}

FormatFactory & FormatFactory::instance()
{
    static FormatFactory ret;
    return ret;
}

VectorWithMemoryTracking<String> FormatFactory::getAllRegisteredNames() const
{
    return KnownFormatNames::instance().getAllRegisteredNames();
}
}
