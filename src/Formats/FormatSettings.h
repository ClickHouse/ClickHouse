#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <Core/Names.h>
#include <Core/ResultColumnOrigin.h>
#include <Formats/FormatSettingsEnums.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>
#include <base/unit.h>

#include <limits>
#include <string_view>

class DateLUTImpl;

namespace DB
{

/// Arrow offsets its `Utf8`, `Binary` and `List` buffers with 32-bit integers, and the Apache Arrow
/// builders additionally reject the last representable value.
constexpr UInt64 MAX_ARROW_BUFFER_SIZE = std::numeric_limits<Int32>::max() - 1;

/// `FormatSettings::CSV` and `FormatSettings::JSON`, at namespace level so that they can be forward-declared.
struct CSVFormatSettings
{
    char delimiter = ',';
    bool allow_single_quotes = true;
    bool allow_double_quotes = true;
    bool serialize_tuple_into_separate_columns = true;
    bool header_serialize_tuple_into_separate_columns = true;
    bool deserialize_separate_columns_into_tuple = true;
    bool empty_as_default = false;
    bool missing_nullable_as_empty_string = false;
    bool crlf_end_of_line = false;
    bool allow_cr_end_of_line = false;
    bool enum_as_number = false;
    bool arrays_as_nested_csv = false;
    String null_representation = "\\N";
    char tuple_delimiter = ',';
    bool use_best_effort_in_schema_inference = true;
    UInt64 skip_first_lines = 0;
    String custom_delimiter;
    bool try_detect_header = true;
    bool skip_trailing_empty_lines = false;
    bool trim_whitespaces = true;
    bool allow_whitespace_or_tab_as_delimiter = false;
    bool allow_variable_number_of_columns = false;
    bool use_default_on_bad_values = false;
    bool try_infer_numbers_from_strings = true;
    bool try_infer_strings_from_quoted_tuples = true;
};

struct JSONFormatSettings
{
    size_t max_depth = 1000;
    bool array_of_rows = false;
    bool quote_64bit_integers = false;
    bool quote_64bit_floats = false;
    bool quote_denormals = true;
    bool quote_decimals = false;
    bool escape_forward_slashes = true;
    bool read_named_tuples_as_objects = false;
    /// Set from `json_extract_named_tuples_as_objects` by the JSON functions only, not by
    /// `getFormatSettings`: the setting governs the `JSONExtract` family, and the `JSON` data
    /// type must keep filling named tuples from arrays positionally.
    bool extract_named_tuples_as_objects = false;
    bool use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = false;
    bool write_named_tuples_as_objects = true;
    bool skip_null_value_in_named_tuples = false;
    bool defaults_for_missing_elements_in_named_tuple = false;
    bool ignore_unknown_keys_in_named_tuple = false;
    bool serialize_as_strings = false;
    bool read_bools_as_numbers = true;
    bool read_bools_as_strings = true;
    bool read_numbers_as_strings = true;
    bool read_objects_as_strings = true;
    bool read_arrays_as_strings = true;
    bool try_infer_numbers_from_strings = false;
    bool validate_types_from_metadata = true;
    bool validate_utf8 = false;
    bool valid_output_on_exception = false;
    bool compact_allow_variable_number_of_columns = false;
    bool try_infer_objects_as_tuples = false;
    bool infer_incomplete_types_as_strings = true;
    bool throw_on_bad_escape_sequence = true;
    bool ignore_unnecessary_fields = true;
    bool empty_as_default = false;
    bool type_json_skip_invalid_typed_paths = false;
    bool type_json_skip_duplicated_paths = false;
    bool type_json_skip_null_typed_paths = false;
    std::optional<size_t> max_dynamic_subcolumns_in_json_type_parsing = std::nullopt;
    bool type_json_allow_duplicated_key_with_literal_and_nested_object = false;
    bool type_json_skip_duplicate_key_detection = false;
    bool type_json_use_partial_match_to_skip_paths_by_regexp = true;
    bool pretty_print = true;
    char pretty_print_indent = ' ';
    size_t pretty_print_indent_multiplier = 4;
    bool infer_array_of_dynamic_from_array_of_different_values = true;
    bool write_map_as_array_of_tuples = false;
    bool read_map_as_array_of_tuples = false;
    bool json_type_escape_dots_in_keys = false;
    /// Preserve floating-point and timestamp types when reconstructing a typed SQL literal.
    bool preserve_literal_types = false;
    /// Only when a declared JSON schema will restore omitted paths on the receiving shard.
    bool omit_default_typed_descendants = false;
    size_t max_row_size_for_json_each_row = 0;
};

/**
  * Various tweaks for input/output formats. Text serialization/deserialization
  * of data types also depend on some of these settings. It is different from
  * FormatFactorySettings in that it has all necessary user-provided settings
  * combined with information from context etc, that we can use directly during
  * serialization. In contrast, FormatFactorySettings' job is to reflect the
  * changes made to user-visible format settings, such as when tweaking the
  * the format for File engine.
  * NOTE Parameters for unrelated formats and unrelated data types are collected
  * in this struct - it prevents modularity, but they are difficult to separate.
  */
struct FormatSettings : FormatSettingsEnums
{
    bool skip_duplicated_fields = false;
    bool skip_unknown_fields = false;
    bool with_names_use_header = false;
    bool with_types_use_header = false;
    bool write_statistics = true;
    bool write_utf8_bom = false;
    bool into_outfile_create_parent_directories = false;
    bool import_nested_json = false;
    bool null_as_default = true;
    bool force_null_for_omitted_fields = false;
    bool decimal_trailing_zeros = false;
    bool always_write_decimal_point_in_float_and_decimal = false;
    UInt64 float_precision = 0;
    bool precise_float_parsing = true;
    bool check_integer_text_overflow = false;
    bool trim_fixed_string = false;
    bool defaults_for_omitted_fields = true;
    bool text_batch_parsing = true;
    bool is_writing_to_terminal = false;
    bool try_infer_variant = false;
    bool detect_utf_bom = true;
    bool utf_replace_invalid_sequences = true;

    /// The zone to read a date/time that declares none in, filled by `getFormatSettings`. Null in
    /// settings built by hand, which then keep the zone of the parsed type.
    const DateLUTImpl * session_time_zone = nullptr;

    bool seekable_read = true;
    UInt64 max_rows_to_read_for_schema_inference = 25000;
    UInt64 max_bytes_to_read_for_schema_inference = 32 * 1024 * 1024;
    /// Internal flag used to surface expensive non-seekable fallbacks only when schema inference
    /// runs for a known format, not while trying multiple candidate formats during detection.
    bool log_full_buffer_fallback_during_schema_inference = false;

    String column_names_for_schema_inference{};
    String schema_inference_hints{};

    /// Cap for power-of-two growth of the JSON column's internal String buffers while materializing (0 = unlimited).
    size_t json_max_string_column_growth_step = 0;

    bool try_infer_integers = true;
    bool try_infer_dates = true;
    bool try_infer_datetimes = true;
    bool try_infer_datetimes_only_datetime64 = false;
    bool try_infer_exponent_floats = false;

    /// The maximum number of steps of the search for the structure of a `Freeform` row, 0 means unlimited.
    UInt64 freeform_max_search_steps = 4096;

    bool allow_special_serialization_kinds = false;

    /// Infers a number, not a `String`, for an integer with leading zeros
    bool allow_number_leading_zeros = false;

    inline static const String FORMAT_SCHEMA_SOURCE_FILE = "file";
    inline static const String FORMAT_SCHEMA_SOURCE_STRING = "string";
    inline static const String FORMAT_SCHEMA_SOURCE_QUERY = "query";

    AggregateFunctionInputFormat aggregate_function_input_format = AggregateFunctionInputFormat::State;

    DateTimeInputFormat date_time_input_format = DateTimeInputFormat::Basic;

    UInt64 schema_inference_make_columns_nullable = 1;
    bool schema_inference_make_json_columns_nullable = false;
    bool schema_inference_allow_nullable_tuple_type = false;

    DateTimeOutputFormat date_time_output_format = DateTimeOutputFormat::Simple;

    /// Read an unquoted number for a `DateTime`/`DateTime64` column as the raw underlying value — seconds for
    /// `DateTime`, ticks at the column precision for `DateTime64` — instead of a Unix timestamp in seconds.
    /// Restores the pre-26.8 behavior (see the `input_format_read_datetime_number_as_raw_value` setting). Also
    /// set by the `YTsaurus` reader, whose `timestamp` types are stored as raw ticks, not seconds.
    bool read_datetime_number_as_raw_value = false;

    IntervalOutputFormat interval_output_format = IntervalOutputFormat::Numeric;

    bool date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = false;

    DateTimeOverflowBehavior date_time_overflow_behavior = DateTimeOverflowBehavior::Ignore;

    [[nodiscard]] bool throwOnDateTimeOverflow() const { return date_time_overflow_behavior == DateTimeOverflowBehavior::Throw; }

    /// Sets the settings that change the text a value is written as (`bool_true_representation`, `float_precision`,
    /// `date_time_output_format`, the `json` settings an object is written with and a few more) to the values of `FormatSettings{}`.
    void useDefaultValueOutputSettings();
    /// Whether these settings have the values of `FormatSettings{}`.
    [[nodiscard]] bool hasDefaultValueOutputSettings() const;

    bool input_format_ipv4_default_on_conversion_error = false;
    bool input_format_ipv6_default_on_conversion_error = false;
    bool check_conversion_from_numbers_to_enum = true;

    UInt64 input_allow_errors_num = 0;
    Float32 input_allow_errors_ratio = 0;

    InputFormatColumnMatchingCaseSensitivity input_format_column_matching_case_sensitivity = InputFormatColumnMatchingCaseSensitivity::AUTO;

    UInt64 client_protocol_version = 0;

    /// The hash of the settings `getFormatSettings` derived this from (see `getFormatSettingsHash`), for
    /// keying a value by the format settings it was read with. Unset when the struct was not built by
    /// `getFormatSettings`. A member changed afterwards is not reflected in it.
    std::optional<UInt64> source_settings_hash = std::nullopt;

    UInt64 max_parser_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH;

    size_t max_threads = 1;

    size_t max_block_size_bytes = 0;
    size_t max_block_wait_ms = 0;
    bool connection_handling = false;

    bool pretty_format = false;

    /// The Arrow extension name both Arrow writers put on a column written as an opaque `Utf8`/`Binary`
    /// column by `TEXT`/`BINARY` above, with the original ClickHouse type name in the extension metadata,
    /// so that a consumer can tell it apart from a genuine string or binary column.
    static constexpr std::string_view ARROW_OPAQUE_EXTENSION_NAME = "clickhouse.opaque";

    struct
    {
        UInt64 max_binary_string_size = 1_GiB;
        UInt64 max_binary_array_size = 1_GiB;
        bool encode_types_in_binary_format = false;
        bool decode_types_in_binary_format = false;
        bool read_json_as_string = false;
        bool write_json_as_string = false;
        bool read_bool_field_as_int = false;
        /// Map a Bool byte other than 0 and 1 to 1 in the row-wise decode. Set by RowBinary input only.
        bool read_nonzero_bool_as_true = false;
        UInt64 max_object_size = 100000;
        /// Max number of type nodes when decoding binary types. 0 == unlimited. The guard applies only to
        /// untrusted input: FormatFactory populates this from input_format_binary_max_type_complexity for real
        /// input formats. A default-constructed FormatSettings (internal decode of already-stored data) leaves
        /// it at 0, so stored/background decode is never limited.
        UInt64 max_binary_type_complexity = 0;
    } binary{};

    struct
    {
        UInt64 row_group_size = 1000000;
        bool low_cardinality_as_dictionary = false;
        bool use_signed_indexes_for_dictionary = false;
        bool use_64_bit_indexes_for_dictionary = false;
        bool allow_missing_columns = false;
        bool skip_columns_with_unsupported_types_in_schema_inference = false;
        bool case_insensitive_column_matching = false;
        bool output_string_as_string = false;
        bool output_fixed_string_as_fixed_byte_array = true;
        ArrowCompression output_compression_method = ArrowCompression::NONE;
        bool output_date_as_uint16 = false;
        bool output_variant_as_json_string = false;
        bool output_uuid_as_fixed_byte_array = false;
        ArrowUnsupportedTypes output_unsupported_types = ArrowUnsupportedTypes::BINARY;
        UInt64 output_record_batch_rows = 0;
        UInt64 output_record_batch_bytes = 0;
        /// Upper bound on one record batch, as opposed to the targets above, which combine small blocks.
        UInt64 output_max_record_batch_bytes = MAX_ARROW_BUFFER_SIZE;
        /// Not settings, but choices of the formats that hand their data over as Arrow arrays (`Vortex`):
        /// a `FixedString` is written as `Utf8` when `output_string_as_string` is set, unless this is unset;
        /// a `DateTime` as a timestamp in seconds instead of `UInt32`; `Nothing` as the Arrow `Null` type.
        bool output_fixed_string_as_string = true;
        bool output_datetime_as_timestamp = false;
        bool output_nothing_as_null = false;
    } arrow{};

    struct AvroSchemaRegistryTimeouts
    {
        UInt64 connection_timeout = 1;
        UInt64 send_timeout = 1;
        UInt64 receive_timeout = 1;
    };

    /// Retry policy for the Confluent Schema Registry HTTP client. Applied to
    /// transient transport-level failures (connection refused, DNS, socket
    /// timeouts) and to retryable HTTP responses (5xx, 408, 429). Schema
    /// validation errors (HTTP 409, malformed Avro JSON) are NOT retried.
    struct AvroSchemaRegistryRetryConfig
    {
        UInt64 max_retries = 5;
        UInt64 initial_backoff_ms = 100;
    };

    struct
    {
        String schema_registry_url;
        AvroSchemaRegistryTimeouts schema_registry_timeouts;
        AvroSchemaRegistryRetryConfig schema_registry_retry;
        String output_codec;
        UInt64 output_sync_interval = 16 * 1024;
        bool allow_missing_fields = false;
        String string_column_pattern;
        UInt64 output_rows_in_file = 1;
        String output_confluent_subject;
    } avro{};

    struct
    {
        String output_blob_type = "deletion-vector-v1";
        String output_field_ids;
        Int64 output_snapshot_id = -1;
        Int64 output_sequence_number = -1;
    } puffin{};

    String bool_true_representation = "true";
    String bool_false_representation = "false";
    bool allow_special_bool_values = true;
    bool allow_special_bool_values_inside_variant = false;
    /// If not null, the non-throwing readers of an integer into `Time` and `Time64` set it to true when they saturate an out-of-range value.
    bool * time_overflow_saturated = nullptr;
    /// If true, a Variant tries its variants in the fallback order of SerializationVariant.
    bool variant_text_fallback_order = false;

    using CSV = CSVFormatSettings;
    CSV csv{};

    struct HiveText
    {
        char fields_delimiter = '\x01';
        char collection_items_delimiter = '\x02';
        char map_keys_delimiter = '\x03';
        bool allow_variable_number_of_columns = true;
        char rows_delimiter = '\n';
        Names input_field_names;
        /// Transient state used only by the HiveText output serialization to track the current
        /// Hive separator nesting level (see getHiveTextDelimiter). Not a user-facing setting.
        size_t nesting_level = 1;
    } hive_text{};

    struct Custom
    {
        std::string result_before_delimiter;
        std::string result_after_delimiter;
        std::string row_before_delimiter;
        std::string row_after_delimiter;
        std::string row_between_delimiter;
        std::string field_delimiter;
        EscapingRule escaping_rule = EscapingRule::Escaped;
        bool try_detect_header = true;
        bool skip_trailing_empty_lines = false;
        bool allow_variable_number_of_columns = false;
    } custom{};

    using JSON = JSONFormatSettings;
    JSON json{};

    struct
    {
        String column_for_object_name{};
    } json_object_each_row{};

    struct
    {
        /// Read.
        bool allow_missing_columns = false;
        bool skip_columns_with_unsupported_types_in_schema_inference = false;
        bool case_insensitive_column_matching = false;
        bool filter_push_down = true;
        bool skip_prewhere_for_matching_row_groups = true;
        bool bloom_filter_push_down = true;
        size_t dictionary_filter_push_down = 1024 * 1024;
        size_t footer_read_size = 0;
        bool page_filter_push_down = true;
        bool use_offset_index = true;
        /// Copied from the `apply_string_filters_during_scan` query setting.
        bool apply_string_filters = false;

        bool enable_json_parsing = true;
        bool preserve_order = false;
        bool enable_row_group_prefetch = true;
        bool verify_checksums = true;
        bool local_time_as_utc = true;
        UnorderedSetWithMemoryTracking<int> skip_row_groups = {};
        UInt64 max_block_size = DEFAULT_BLOCK_SIZE;
        size_t prefer_block_bytes = DEFAULT_BLOCK_SIZE * 256;
        size_t local_read_min_bytes_for_seek = 8192;
        bool adaptive_remote_min_bytes_for_seek = true;
        size_t filesystem_cache_min_bytes_for_seek = 8192;
        size_t filesystem_cache_min_column_chunk_bytes_for_page_read = 4ul << 20;
        size_t memory_low_watermark = 2ul << 20;
        size_t memory_high_watermark = 4ul << 30;

        /// Write.
        UInt64 row_group_rows = 1000000;
        UInt64 row_group_bytes = 512 * 1024 * 1024;
        bool output_string_as_string = false;
        bool output_fixed_string_as_fixed_byte_array = true;
        bool output_wide_integer_as_decimal = false;
        bool output_datetime_as_uint32 = false;
        bool output_date_as_uint16 = false;
        bool output_enum_as_byte_array = false;

        bool parallel_encoding = true;
        bool write_page_index = false;
        bool write_bloom_filter = false;
        bool write_checksums = true;
        bool use_alp_encoding = false;
        bool use_data_page_v2 = false;
        ParquetCompression output_compression_method = ParquetCompression::SNAPPY;
        uint64_t output_compression_level;
        size_t data_page_size = 1024 * 1024;
        size_t data_page_row_limit = 20000;
        size_t write_batch_size = 1024;
        double bloom_filter_bits_per_value = 10.5;
        size_t bloom_filter_flush_threshold_bytes = 1024 * 1024 * 128;
        bool allow_geoparquet_parser = true;
        bool detect_variant_by_structure = true;
        bool spatial_filter_push_down = true;
        bool write_geometadata = true;
        bool write_geometry_logical_type = false;
        bool write_file_logical_type = false;
        size_t max_dictionary_size = 1024 * 1024;
    } parquet{};

    struct MCAP
    {
        bool allow_truncated_file = false;
    } mcap{};

    struct PCAP
    {
        UInt64 max_block_size = DEFAULT_BLOCK_SIZE;
        size_t prefer_block_bytes = DEFAULT_BLOCK_SIZE * 256;
    } pcap{};

    struct Pretty
    {
        UInt64 max_rows = 10000;
        UInt64 max_column_pad_width = 250;
        UInt64 max_column_name_width_cut_to = 24;
        UInt64 max_column_name_width_min_chars_to_cut = 4;
        UInt64 max_value_width = 10000;
        UInt64 max_value_width_apply_for_single_value = false;
        bool highlight_digit_groups = true;
        bool highlight_trailing_spaces = true;
        bool display_control_characters = true;
        bool multiline_fields = true;
        /// Set to 2 for auto
        UInt64 color = 2;

        bool row_numbers = false;
        UInt64 single_large_number_tip_threshold = 1'000'000;
        UInt64 display_footer_column_names = 1;
        UInt64 display_footer_column_names_min_rows = 50;

        UInt64 squash_consecutive_ms = 50;
        UInt64 squash_max_wait_ms = 1000;
        /// Set to 2 for auto
        UInt64 glue_chunks = 2;

        bool fallback_to_vertical = true;
        UInt64 fallback_to_vertical_max_rows_per_chunk = 100;
        UInt64 fallback_to_vertical_min_columns = 5;
        UInt64 fallback_to_vertical_min_table_width = 250;

        bool named_tuples_as_json = true;
        bool named_tuples_as_subcolumns = true;

        bool use_nbsp_for_padding = false;

        enum class Charset : uint8_t
        {
            UTF8,
            ASCII,
        };

        Charset charset = Charset::UTF8;
    } pretty{};

    struct
    {
        bool input_flatten_google_wrappers = false;
        bool output_nullables_with_google_wrappers = false;
        /**
         * Some buffers (kafka / rabbit) split the rows internally using callback,
         * and always send one row per message, so we can push there formats
         * without framing / delimiters (like ProtobufSingle). In other cases,
         * we have to enforce exporting at most one row in the format output,
         * because Protobuf without delimiters is not generally useful.
         */
        bool allow_multiple_rows_without_delimiter = false;
        bool skip_fields_with_unsupported_types_in_schema_inference = false;
        bool use_autogenerated_schema = true;
        std::string google_protos_path;
        bool oneof_presence =  false;
    } protobuf{};

    struct
    {
        uint32_t client_capabilities = 0;
        size_t max_packet_size = 0;
        uint8_t * sequence_id = nullptr; /// Not null if it's MySQLWire output format used to handle MySQL protocol connections.
        /**
         * COM_QUERY uses Text ResultSet
         * https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_query_response_text_resultset.html
         * COM_STMT_EXECUTE uses Binary Protocol ResultSet
         * https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_execute_response.html
         * By default, use Text ResultSet.
         */
        bool binary_protocol = false;
        /// The table columns the result columns come from, reported in the column definitions. Not owned; may be null.
        const ResultColumnOrigins * result_column_origins = nullptr;
    } mysql_wire{};

    struct
    {
        std::string regexp;
        EscapingRule escaping_rule = EscapingRule::Raw;
        bool skip_unmatched = false;
    } regexp{};

    struct
    {
        std::string format_schema_source = FORMAT_SCHEMA_SOURCE_FILE;
        std::string format_schema;
        std::string format_schema_message_name;
        std::string format_schema_path;
        bool is_server = false;
        std::string output_format_schema;
        /// Runs the schema query of `format_schema_source = 'query'` when the thread has no user.
        ContextPtr definer_context;
    } schema{};

    struct
    {
        String resultset_format;
        String row_format;
        String row_between_delimiter;
        String row_format_template;
        String resultset_format_template;
    } template_settings{};

    struct
    {
        bool empty_as_default = false;
        bool crlf_end_of_line = false;
        String null_representation = "\\N";
        bool enum_as_number = false;
        bool use_best_effort_in_schema_inference = true;
        UInt64 skip_first_lines = 0;
        bool try_detect_header = true;
        bool skip_trailing_empty_lines = false;
        bool allow_variable_number_of_columns = false;
        bool crlf_end_of_line_input = false;
    } tsv{};

    struct
    {
        bool interpret_expressions = true;
        bool deduce_templates_of_expressions = true;
        bool accurate_types_of_literals = true;
        bool allow_data_after_semicolon = false;
        bool escape_quote_with_quote = false;
        /// Not a setting: `StorageMySQL` sets it for the values it sends to MySQL. Strings are written as
        /// MySQL string literals (`writeQuotedStringMySQL`), whatever `escape_quote_with_quote` is.
        bool mysql_string_literals = false;
    } values{};

    struct
    {
        bool allow_missing_columns = false;
        int64_t row_batch_size = 100'000;
        bool skip_columns_with_unsupported_types_in_schema_inference = false;
        bool case_insensitive_column_matching = false;
        UnorderedSetWithMemoryTracking<int> skip_stripes = {};
        bool output_string_as_string = false;
        ORCCompression output_compression_method = ORCCompression::NONE;
        bool filter_push_down = true;
        UInt64 output_row_index_stride = 10'000;
        String reader_time_zone_name = "GMT";
        bool dictionary_as_low_cardinality = true;
        String writer_time_zone_name = "GMT";
        double output_dictionary_key_size_threshold = 0.0;
        UInt64 output_compression_block_size = 256 * 1024; /// 256 KiB
    } orc{};

    struct
    {
        bool filter_push_down = true;
        bool preserve_order = false;
        size_t max_block_size = DEFAULT_BLOCK_SIZE;
        bool output_string_as_string = true;
        VortexCompression output_compression = VortexCompression::DEFAULT;
        bool parallel_encoding = true;
        /// The presets of single columns, which replace `output_compression` for them. The output format
        /// parses their names, because `getFormatSettings` runs for every query and must not throw on them.
        VectorWithMemoryTracking<std::pair<String, String>> output_compression_by_column;
    } vortex{};

    struct CapnProto
    {
        CapnProtoEnumComparingMode enum_comparing_mode = CapnProtoEnumComparingMode::BY_VALUES;
        bool skip_fields_with_unsupported_types_in_schema_inference = false;
        bool use_autogenerated_schema = true;
        UInt64 max_message_size = 1_GiB; /// Maximum size of a single CapnProto message
    } capn_proto{};

    struct
    {
        UInt64 number_of_columns = 0;
        MsgPackUUIDRepresentation output_uuid_representation = MsgPackUUIDRepresentation::EXT;
    } msgpack{};

    struct MySQLDump
    {
        String table_name;
        bool map_column_names = true;
    } mysql_dump{};

    struct
    {
        UInt64 width = 1024;
        UInt64 height = 1024;
        String terminal_mode;
        UInt64 time_multiplier_seconds = 1;
        UInt64 time_divisor_seconds = 60;
        bool streaming_animation = false;
    } image{};

    struct
    {
        ChartType type = ChartType::Auto;
        ChartOutput output = ChartOutput::Auto;
        String x;
        String y;
        String series;
        String value;
        String title;
        /// In characters and lines, for the text.
        UInt64 text_width = 0;
        UInt64 text_height = 0;
        /// In pixels, for the image.
        UInt64 image_width = 0;
        UInt64 image_height = 0;
        UInt64 grid_size = 0;
        UInt64 max_rows = 1000000;
    } chart{};

    struct
    {
        UInt64 max_batch_size = DEFAULT_BLOCK_SIZE;
        String table_name = "table";
        bool include_column_names = true;
        bool use_replace = false;
        bool quote_names = true;
    } sql_insert{};

    struct
    {
        String input_table_name;
        String output_table_name = "table";
    } sqlite{};

    struct
    {
        String sheet;
        String range;
        /// Not set means automatic detection.
        std::optional<bool> header;
        bool skip_empty_rows = true;
        String output_sheet_name = "Sheet1";
        bool output_write_header = true;
    } excel{};

    struct
    {
        bool output_string_as_string;
        bool skip_fields_with_unsupported_types_in_schema_inference;
    } bson{};

    struct
    {
        bool allow_types_conversion = true;
        bool encode_types_in_binary_format = false;
        bool decode_types_in_binary_format = false;
        bool write_json_as_string = false;
        bool use_flattened_dynamic_and_json_serialization = false;
        bool write_header_for_empty_result = true;
    } native{};

    struct
    {
        bool valid_output_on_exception = false;
    } xml{};

    struct
    {
        bool escape_special_characters = false;
    } markdown{};

    struct
    {
        UnsupportedGeometryHandling unsupported_geometry_handling = UnsupportedGeometryHandling::Throw;
        bool validate_geometry = true;
    } geojson{};

    [[nodiscard]] const FormatSettings & getInferredJSONSettings() const &;
    [[nodiscard]] const FormatSettings & getInferredJSONSettings() const && = delete;
};

/// Declared timestamps use Unix seconds or UTC text to disambiguate DST overlaps.
/// Inferred members need a string so that a number is not mistaken for an integer.
inline const FormatSettings & getJSONLiteralSettings(
    bool inferred, FormatSettingsEnums::DateTimeInputFormat input_format = FormatSettingsEnums::DateTimeInputFormat::Basic)
{
    static const FormatSettings inferred_settings = []
    {
        FormatSettings settings;
        settings.json.json_type_escape_dots_in_keys = true;
        settings.json.preserve_literal_types = true;
        return settings;
    }();
    static const FormatSettings typed_settings = []
    {
        auto settings = inferred_settings;
        /// RapidJSON converts integer tokens outside the 64-bit range to Float64.
        /// Only declared paths can read quoted numbers back without type inference.
        settings.json.quote_64bit_integers = true;
        settings.json.omit_default_typed_descendants = true;
        settings.json.quote_decimals = true;
        settings.date_time_output_format = FormatSettings::DateTimeOutputFormat::UnixTimestamp;
        return settings;
    }();
    if (inferred)
        return inferred_settings;

    /// Both best-effort readers accept the same UTC timestamps.
    static const FormatSettings best_effort_settings = []
    {
        auto settings = typed_settings;
        settings.date_time_input_format = FormatSettings::DateTimeInputFormat::BestEffort;
        return settings;
    }();
    return input_format == FormatSettings::DateTimeInputFormat::Basic ? typed_settings : best_effort_settings;
}

inline const FormatSettings & FormatSettings::getInferredJSONSettings() const &
{
    return json.preserve_literal_types ? getJSONLiteralSettings(/*inferred=*/true) : *this;
}

/// Constructing `FormatSettings` is not cheap, so callers without settings share this default-constructed instance.
[[nodiscard]] inline const FormatSettings & getDefaultFormatSettings()
{
    static const FormatSettings settings;
    return settings;
}

}
