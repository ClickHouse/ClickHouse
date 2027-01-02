#include <Interpreters/Cache/QueryConditionCache.h>
#include <base/arithmeticOverflow.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Formats/FormatFilterInfo.h>
#include <Storages/ColumnsDescription.h>
#include <IO/WriteHelpers.h>

namespace ProfileEvents
{
    extern const Event QueryConditionCacheHits;
    extern const Event QueryConditionCacheMisses;
}

namespace CurrentMetrics
{
    extern const Metric QueryConditionCacheBytes;
    extern const Metric QueryConditionCacheEntries;
}

namespace DB
{

namespace FailPoints
{
    extern const char query_condition_cache_pause_before_caching_match_counts[];
}

namespace Setting
{
    /// There are way too many format settings to handle extern declarations manually.
#define DECLARE_FORMAT_EXTERN(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    extern const Settings ## TYPE NAME;
FORMAT_FACTORY_SETTINGS(DECLARE_FORMAT_EXTERN, INITIALIZE_SETTING_EXTERN)
#undef DECLARE_FORMAT_EXTERN

    extern const SettingsBool formatdatetime_f_prints_single_zero;
    extern const SettingsBool formatdatetime_f_prints_scale_number_of_digits;
    extern const SettingsBool formatdatetime_parsedatetime_m_is_month_name;
    extern const SettingsBool formatdatetime_format_without_leading_zeros;
    extern const SettingsBool formatdatetime_e_with_space_padding;
    extern const SettingsBool parsedatetime_parse_without_leading_zeros;
    extern const SettingsBool parsedatetime_e_requires_space_padding;
    extern const SettingsBool function_locate_has_mysql_compatible_argument_order;
    extern const SettingsBool function_concat_appends_elements_to_arrays_and_tuples;
    extern const SettingsBool least_greatest_legacy_null_behavior;
    extern const SettingsBool h3togeo_lon_lat_result_order;
    extern const SettingsGeoToH3ArgumentOrder geotoh3_argument_order;
    extern const SettingsBool splitby_max_substrings_includes_remaining_string;
    extern const SettingsBool count_matches_stop_at_empty_match;
    extern const SettingsUInt64 function_visible_width_behavior;
    extern const SettingsBool function_json_value_return_type_allow_complex;
    extern const SettingsBool functions_h3_default_if_invalid;
    extern const SettingsBool cast_ipv4_ipv6_default_on_conversion_error;
    extern const SettingsBool decimal_check_overflow;
    extern const SettingsBool validate_enum_literals_in_operators;
    extern const SettingsBool use_variant_default_implementation_for_comparisons;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
    extern const SettingsBool variant_throw_on_type_mismatch;
    extern const SettingsBool dynamic_throw_on_type_mismatch;
    extern const SettingsBool json_extract_use_cast_string_to_date_time_mode;
    extern const SettingsBool allow_simdjson;
    extern const SettingsBool cast_string_to_variant_use_inference;
    extern const SettingsBool cast_string_to_dynamic_use_inference;
    extern const SettingsAggregateFunctionInputFormat aggregate_function_input_format;
    extern const SettingsBool print_pretty_type_names;
    extern const SettingsBool implicit_select;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsUInt64 function_range_max_elements_in_block;
    extern const SettingsUInt64 highlight_max_matches_per_row;
    extern const SettingsUInt64 regexp_max_matches_per_row;
    extern const SettingsUInt64 extract_key_value_pairs_max_pairs_per_row;
    extern const SettingsUInt64 max_wkb_geometry_elements;
    extern const SettingsUInt64 function_base58_max_input_size;
    extern const SettingsBool validate_polygons;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool short_circuit_function_evaluation_reorder_arguments;
    extern const SettingsBool short_circuit_function_evaluation_for_nulls;
    extern const SettingsDouble short_circuit_function_evaluation_for_nulls_threshold;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

UInt64 queryConditionCacheSettingsSalt(const Settings & settings)
{
    /// Registration rule: a setting belongs here when a function captures it at build time (in its constructor
    /// or `build`), it changes the value the function returns, and nothing about it reaches
    /// `ActionsDAG::Node::updateHash` (which sees only the function name, the result type name, the children and
    /// the constant values). A setting that changes the result *type* is already covered by the type name in the
    /// hash and does not need an entry.
    /// Strings are hashed with their length first, so two adjacent ones cannot trade characters.
    SipHash hash;
    /// `formatDateTime` / `parseDateTime`.
    hash.update(settings[Setting::formatdatetime_f_prints_single_zero].value);
    hash.update(settings[Setting::formatdatetime_f_prints_scale_number_of_digits].value);
    hash.update(settings[Setting::formatdatetime_parsedatetime_m_is_month_name].value);
    hash.update(settings[Setting::formatdatetime_format_without_leading_zeros].value);
    hash.update(settings[Setting::formatdatetime_e_with_space_padding].value);
    hash.update(settings[Setting::parsedatetime_parse_without_leading_zeros].value);
    hash.update(settings[Setting::parsedatetime_e_requires_space_padding].value);
    /// `locate` swaps its haystack and needle arguments.
    hash.update(settings[Setting::function_locate_has_mysql_compatible_argument_order].value);
    /// `concat` with a leading `Dynamic` argument returns `Nullable(String)` in both modes, with different values.
    hash.update(settings[Setting::function_concat_appends_elements_to_arrays_and_tuples].value);
    /// `least` / `greatest` propagate or skip NULL arguments.
    hash.update(settings[Setting::least_greatest_legacy_null_behavior].value);
    /// `h3ToGeo` swaps the tuple elements, `geoToH3` swaps the arguments.
    hash.update(settings[Setting::h3togeo_lon_lat_result_order].value);
    hash.update(static_cast<UInt64>(settings[Setting::geotoh3_argument_order].value));
    /// `splitBy*` with `max_substrings`, `countMatches`, `visibleWidth`, `JSON_VALUE`.
    hash.update(settings[Setting::splitby_max_substrings_includes_remaining_string].value);
    hash.update(settings[Setting::count_matches_stop_at_empty_match].value);
    hash.update(settings[Setting::function_visible_width_behavior].value);
    hash.update(settings[Setting::function_json_value_return_type_allow_complex].value);
    /// Return a default instead of throwing: a verdict written by the lenient session must not be served to a
    /// session that is supposed to see the exception.
    hash.update(settings[Setting::functions_h3_default_if_invalid].value);
    hash.update(settings[Setting::cast_ipv4_ipv6_default_on_conversion_error].value);
    /// The comparison functions freeze this state in `ComparisonParams` when they are built: it decides how a
    /// string literal compared to a `DateTime` / `Enum` / `Decimal` column is parsed and whether an
    /// out-of-range or invalid literal compares or throws.
    hash.update(settings[Setting::decimal_check_overflow].value);
    hash.update(settings[Setting::validate_enum_literals_in_operators].value);
    hash.update(settings[Setting::use_variant_default_implementation_for_comparisons].value);
    hash.update(static_cast<UInt64>(settings[Setting::cast_string_to_date_time_mode].value));
    /// The `Variant` / `Dynamic` function adaptors freeze this strictness when the function is built and then
    /// decide per alternative whether an incompatible type throws or evaluates to `NULL`. The result type is
    /// the same either way, so a lenient session must not prime a "no marks match" verdict for a strict one,
    /// which is supposed to see the exception.
    hash.update(settings[Setting::variant_throw_on_type_mismatch].value);
    hash.update(settings[Setting::dynamic_throw_on_type_mismatch].value);
    /// The `JSON*` functions snapshot a whole `FormatSettings` in `JSONOverloadResolver`, and `JSON_VALUE` /
    /// `JSON_QUERY` / `JSON_EXISTS` snapshot the parser choice in the `FunctionSQLJSON` constructor. Those decide
    /// how a JSON scalar is parsed into the result type and whether a duplicated or null typed path is skipped or
    /// throws, without changing the function name or the result type, so the DAG hash cannot tell two such
    /// predicates apart. (`cast_string_to_date_time_mode`, which `JSONOverloadResolver` latches into
    /// `format_settings.date_time_input_format`, is already registered above, and so is `date_time_input_format`. The JSONPath parser limits
    /// `max_parser_depth` / `max_parser_backtracks` would not be needed for this family alone: the path is a
    /// constant, so exceeding them raises `TOO_DEEP_RECURSION` while it is parsed, before any mark is read. They
    /// are registered below for `formatQuery`, which parses a column value per row.)
    hash.update(settings[Setting::precise_float_parsing].value);
    hash.update(settings[Setting::input_format_read_datetime_number_as_raw_value].value);
    hash.update(settings[Setting::input_format_json_try_infer_numbers_from_strings].value);
    hash.update(settings[Setting::input_format_try_infer_dates].value);
    hash.update(settings[Setting::input_format_try_infer_datetimes].value);
    hash.update(settings[Setting::input_format_try_infer_datetimes_only_datetime64].value);
    hash.update(settings[Setting::schema_inference_make_columns_nullable].valueOr(2));
    hash.update(settings[Setting::type_json_skip_duplicated_paths].value);
    hash.update(settings[Setting::type_json_skip_null_typed_paths].value);
    hash.update(settings[Setting::type_json_allow_duplicated_key_with_literal_and_nested_object].value);
    hash.update(settings[Setting::allow_simdjson].value);
    hash.update(settings[Setting::json_extract_use_cast_string_to_date_time_mode].value);
    /// The conversion functions (`toString`, `toDateTime`, `toDecimal*`, `toIPv4`, `CAST`, ...) snapshot a whole
    /// `FormatSettings` and a few more settings in `FunctionConvertSettings` when they are built, and the text
    /// serializations they call for a `String` source or target read it: `toString(d)` of a `DateTime64(1)` column
    /// is `'2024-05-05 10:00:00.0'` or `'2024-05-05 10:00:00'` depending on
    /// `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands`, `toString(b)` of a `Bool` column
    /// is whatever `bool_true_representation` says, and `toString` of an `Array(DateTime)` renders the elements
    /// as `'1714903200'` under `date_time_output_format = 'unix_timestamp'`, all with the same result type, so a
    /// "no marks match" verdict written under one value must not be served under the other. The same goes for
    /// whether an out-of-range or invalid value saturates, becomes a default or throws. (Settings that only
    /// change the result type, such as `cast_keep_nullable`, are covered by the type name in the DAG hash.)
    hash.update(static_cast<UInt64>(settings[Setting::date_time_overflow_behavior].value));
    hash.update(static_cast<UInt64>(settings[Setting::date_time_input_format].value));
    hash.update(static_cast<UInt64>(settings[Setting::date_time_output_format].value));
    hash.update(settings[Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands].value);
    hash.update(static_cast<UInt64>(settings[Setting::interval_output_format].value));
    hash.update(settings[Setting::bool_true_representation].value.size());
    hash.update(settings[Setting::bool_true_representation].value);
    hash.update(settings[Setting::bool_false_representation].value.size());
    hash.update(settings[Setting::bool_false_representation].value);
    hash.update(settings[Setting::allow_special_bool_values_inside_variant].value);
    hash.update(settings[Setting::output_format_decimal_trailing_zeros].value);
    hash.update(settings[Setting::output_format_always_write_decimal_point_in_float_and_decimal].value);
    hash.update(settings[Setting::output_format_float_precision].value);
    hash.update(settings[Setting::output_format_trim_fixed_string].value);
    hash.update(settings[Setting::output_format_pretty_grid_charset].value.size());
    hash.update(settings[Setting::output_format_pretty_grid_charset].value);
    hash.update(settings[Setting::output_format_values_escape_quote_with_quote].value);
    hash.update(settings[Setting::input_format_null_as_default].value);
    hash.update(settings[Setting::input_format_tsv_enum_as_number].value);
    hash.update(settings[Setting::input_format_tsv_use_best_effort_in_schema_inference].value);
    hash.update(settings[Setting::input_format_try_infer_integers].value);
    hash.update(settings[Setting::input_format_try_infer_exponent_floats].value);
    hash.update(settings[Setting::input_format_try_infer_variants].value);
    hash.update(settings[Setting::input_format_ipv4_default_on_conversion_error].value);
    hash.update(settings[Setting::input_format_ipv6_default_on_conversion_error].value);
    hash.update(settings[Setting::check_conversion_from_numbers_to_enum].value);
    hash.update(settings[Setting::type_json_skip_invalid_typed_paths].value);
    hash.update(settings[Setting::type_json_use_partial_match_to_skip_paths_by_regexp].value);
    hash.update(settings[Setting::json_type_escape_dots_in_keys].value);
    hash.update(settings[Setting::cast_string_to_variant_use_inference].value);
    hash.update(settings[Setting::cast_string_to_dynamic_use_inference].value);
    hash.update(static_cast<UInt64>(settings[Setting::aggregate_function_input_format].value));
    /// `toTypeName` latches `print_pretty_type_names` and returns `getPrettyName()` or `getName()` of the same type,
    /// and `formatQuery` / `formatQuerySingleLine` (and their `OrNull` variants) snapshot the parser settings when
    /// they are built: `implicit_select` decides whether `'1 + 1'` is a query or a parse error, the parser limits
    /// decide whether a long or deeply nested query is formatted or throws, and `print_pretty_type_names` decides
    /// how the data types in it are rendered. The result type is `String` (or `Nullable(String)`) either way.
    hash.update(settings[Setting::print_pretty_type_names].value);
    hash.update(settings[Setting::implicit_select].value);
    hash.update(settings[Setting::max_query_size].value);
    hash.update(settings[Setting::max_parser_depth].value);
    hash.update(settings[Setting::max_parser_backtracks].value);
    /// `parseQueryToJSON` and `formatQueryFromJSON` also snapshot the AST limits and
    /// `allow_settings_after_format_in_insert`, which decide whether a query is converted or throws.
    hash.update(settings[Setting::max_ast_depth].value);
    hash.update(settings[Setting::max_ast_elements].value);
    hash.update(settings[Setting::allow_settings_after_format_in_insert].value);
    /// Per-row limits that a function captures when it is built and that decide between a result and an
    /// exception (`range`, `highlight`, `extractAllGroups*`, `readWKB*`, `base58Decode` and friends), or that
    /// truncate the result (`extractKeyValuePairs` returns at most that many pairs). `validate_polygons` decides
    /// whether `pointInPolygon` rejects an invalid polygon or computes with it. A lenient session must not prime
    /// a "no marks match" verdict that a stricter session is then served instead of its rows or its exception.
    hash.update(settings[Setting::function_range_max_elements_in_block].value);
    hash.update(settings[Setting::highlight_max_matches_per_row].value);
    hash.update(settings[Setting::regexp_max_matches_per_row].value);
    hash.update(settings[Setting::extract_key_value_pairs_max_pairs_per_row].value);
    hash.update(settings[Setting::max_wkb_geometry_elements].value);
    hash.update(settings[Setting::function_base58_max_input_size].value);
    hash.update(settings[Setting::validate_polygons].value);
    /// Execution settings that never reach the DAG at all. `ExpressionActions` reads `short_circuit_function_evaluation`
    /// to decide whether the branches of `if` / `multiIf` / `and` / `or` are evaluated only on the rows that need
    /// them or on every row, so `if(flag, intDiv(42, x), 0) = 1` over rows with `flag = 0, x = 0` matches no row
    /// under `'enable'` and throws under `'disable'`. `IExecutableFunction` snapshots the two `..._for_nulls`
    /// settings in its constructor: with them, a function is not evaluated at all for the rows where an argument is
    /// `NULL`; without them, it is evaluated on the values stored behind the `NULL`s and may throw on them. The
    /// DAG and the result type are identical in both modes.
    hash.update(static_cast<UInt64>(settings[Setting::short_circuit_function_evaluation].value));
    /// Evaluating a cheap argument of `and` / `or` before a heavy one changes nothing but the rows the heavy one is
    /// evaluated on, so like the setting above it decides whether the heavy one throws on the rows it would skip.
    hash.update(settings[Setting::short_circuit_function_evaluation_reorder_arguments].value);
    hash.update(settings[Setting::short_circuit_function_evaluation_for_nulls].value);
    hash.update(settings[Setting::short_circuit_function_evaluation_for_nulls_threshold].value);
    /// `session_timezone` is not read by any function when it is built: `DateLUT::instance()` looks it up in the
    /// query context every time a function needs the implicit time zone, which is what `toDateTime(s)`,
    /// `parseDateTime(s, format)` and their relatives do for a `String` argument without an explicit time zone
    /// (`KeyCondition` refuses to analyze exactly these for the same reason). The result type is the plain
    /// `DateTime` without a time zone in its name, so the same `s` parses to a different Unix timestamp in two
    /// sessions with an identical DAG hash.
    hash.update(settings[Setting::session_timezone].value.size());
    hash.update(settings[Setting::session_timezone].value);
    return hash.get64();
}

UInt64 queryConditionCacheHash(UInt64 condition_dag_hash, UInt64 settings_salt)
{
    SipHash hash;
    hash.update(condition_dag_hash);
    hash.update(settings_salt);
    return hash.get64();
}

QueryConditionCache::Key QueryConditionCache::makeKey(const UUID & table_id, const String & part_name, UInt64 condition_hash)
{
    SipHash hash;
    hash.update(table_id);
    hash.update(part_name);
    hash.update(condition_hash);
    return hash.get128();
}

UUID QueryConditionCache::getTableIdForFileEntries(
    const UUID & table_uuid,
    std::string_view format,
    std::string_view compression_method,
    const ColumnsDescription & columns,
    const ColumnMapper * column_mapper,
    const FormatSettings * format_settings)
{
    if (table_uuid != UUIDHelpers::Nil)
        return table_uuid;
    /// Each string is preceded by its length, so the boundaries between them are unambiguous.
    const String structure = columns.toString(/*include_comments=*/false);
    SipHash hash;
    hash.update(format.size());
    hash.update(format);
    hash.update(compression_method.size());
    hash.update(compression_method);
    hash.update(structure.size());
    hash.update(structure);
    if (column_mapper)
    {
        /// Sorted, because the order of an `unordered_map` is not stable.
        const auto & encoding = column_mapper->getStorageColumnEncoding();
        std::vector<std::pair<std::string_view, Int64>> sorted_encoding(encoding.begin(), encoding.end());
        std::sort(sorted_encoding.begin(), sorted_encoding.end());
        hash.update(sorted_encoding.size());
        for (const auto & [name, field_id] : sorted_encoding)
        {
            hash.update(name.size());
            hash.update(name);
            hash.update(field_id);
        }
        /// The value read for a field absent from the file.
        hash.update(column_mapper->getIcebergInitialDefaultsHash());
    }
    hash.update(format_settings != nullptr);
    if (format_settings)
        hash.update(fileFormatPruningSettingsSalt(*format_settings));
    UInt128 table_id = hash.get128();
    /// A `Nil` id would disable the cache.
    if (table_id == 0)
        table_id = 1;
    return UUID(table_id);
}

String QueryConditionCache::makeFilePartName(const String & path, std::string_view version_token)
{
    /// NUL cannot occur in a file path or in a version token, so it is an unambiguous separator.
    String part_name = path;
    part_name.push_back('\0');
    part_name.append(version_token);
    return part_name;
}

size_t QueryConditionCache::EntryWeight::operator()(const Entry & entry) const
{
    size_t memory = sizeof(Key) + sizeof(Entry);
    /// Estimate the memory size of `std::vector<bool>` (it uses bit-packing internally)
    /// Round up to bytes.
    memory += (entry.matching_marks.capacity() + 7) / 8;
#if defined(DEBUG_OR_SANITIZER_BUILD)
    memory += entry.part_name.capacity() + entry.condition.capacity();
#endif
    return memory;
}

size_t QueryConditionCache::CountsEntryWeight::forMarks(size_t marks_count)
{
    size_t bytes = 0;
    if (common::mulOverflow(marks_count, sizeof(MatchCounts::value_type), bytes)
        || common::addOverflow(bytes, sizeof(Key) + sizeof(CountsEntry), bytes))
        return std::numeric_limits<size_t>::max();
    return bytes;
}

size_t QueryConditionCache::CountsEntryWeight::operator()(const CountsEntry & entry) const
{
    return forMarks(entry.match_counts.capacity());
}

QueryConditionCache::QueryConditionCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
    : cache(cache_policy, CurrentMetrics::QueryConditionCacheBytes, CurrentMetrics::QueryConditionCacheEntries, max_size_in_bytes, 0, size_ratio)
    /// Always LRU: its size follows the free space of `cache`, which changes with every new entry of `cache`.
    , counts_cache("LRU", CurrentMetrics::QueryConditionCacheBytes, CurrentMetrics::QueryConditionCacheEntries, max_size_in_bytes, 0, size_ratio)
{
}

size_t QueryConditionCache::fitMatchCountsIntoFreeSpace()
{
    size_t max_size_in_bytes = cache.maxSizeInBytes();
    size_t free_space = max_size_in_bytes - std::min(cache.sizeInBytes(), max_size_in_bytes);
    counts_cache.setMaxSizeInBytes(free_space);
    return free_space;
}

void QueryConditionCache::write(
    const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
    const MarkRanges & mark_ranges, size_t marks_count, bool has_final_mark)
{
    if (table_id == UUIDHelpers::Nil)
        return; /// Issue #92863: Certain database engines provide no table UUIDs

    Key key = makeKey(table_id, part_name, condition_hash);

#if defined(DEBUG_OR_SANITIZER_BUILD)
    auto load_func = [&](){ return std::make_shared<Entry>(marks_count, table_id, part_name, condition_hash, condition); };
#else
    auto load_func = [&](){ return std::make_shared<Entry>(marks_count); };
#endif

    auto [entry, inserted] = cache.getOrSet(key, load_func);

    /// An entry with another number of marks was written for an earlier part with the same name.
    if (entry->matching_marks.size() != marks_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The query condition cache entry for part {} has {} marks instead of {}",
            part_name, entry->matching_marks.size(), marks_count);

    /// Take the space back from the match counts. Skipping it when none are cached is safe: `writeMatchCounts` refits after inserting.
    if (inserted && counts_cache.sizeInBytes() != 0)
    {
        std::lock_guard counts_size_lock(counts_size_mutex);
        fitMatchCountsIntoFreeSpace();
    }

    /// Try to avoid acquiring the RW lock below (*) by early-ing out. Matters for systems with lots of cores.
    {
        std::shared_lock shared_lock(entry->mutex); /// cheap

        bool need_not_update_marks = true;
        for (const auto & mark_range : mark_ranges)
        {
            /// If the bits are already in the desired state (false), we don't need to update them.
            need_not_update_marks = std::all_of(entry->matching_marks.begin() + mark_range.begin,
                                                entry->matching_marks.begin() + mark_range.end,
                                                [](auto b) { return b == false; });
            if (!need_not_update_marks)
                break;
        }

        /// Do we either have no final mark or final mark is already in the desired state?
        bool need_not_update_final_mark = !has_final_mark || entry->matching_marks[marks_count - 1] == false;

        if (need_not_update_marks && need_not_update_final_mark)
            return;
    }

    {
        std::lock_guard lock(entry->mutex); /// (*)

        chassert(marks_count == entry->matching_marks.size());

        /// The input mark ranges are the areas which the scan can skip later on.
        for (const auto & mark_range : mark_ranges)
            std::fill(entry->matching_marks.begin() + mark_range.begin, entry->matching_marks.begin() + mark_range.end, false);

        if (has_final_mark)
            entry->matching_marks[marks_count - 1] = false;
    }

    LOG_TEST(
        logger,
        "{} entry for table_id: {}, part_name: {}, condition_hash: {}, condition: {}, marks_count: {}, has_final_mark: {}",
        inserted ? "Inserted" : "Updated",
        table_id,
        part_name,
        condition_hash,
        condition,
        marks_count,
        has_final_mark);
}

std::optional<QueryConditionCache::MatchingMarks> QueryConditionCache::read(const UUID & table_id, const String & part_name, UInt64 condition_hash, bool increment_profile_events)
{
    if (table_id == UUIDHelpers::Nil)
        return {}; /// Issue #92864: Certain database engines provide no table UUIDs

    Key key = makeKey(table_id, part_name, condition_hash);

    if (auto entry = cache.get(key))
    {
        if (increment_profile_events)
            ProfileEvents::increment(ProfileEvents::QueryConditionCacheHits);

        std::shared_lock lock(entry->mutex);

        LOG_TEST(
            logger,
            "Read entry for table_uuid: {}, part: {}, condition_hash: {}",
            table_id,
            part_name,
            condition_hash);

        return {entry->matching_marks};
    }
    else
    {
        if (increment_profile_events)
            ProfileEvents::increment(ProfileEvents::QueryConditionCacheMisses);

        LOG_TEST(
            logger,
            "Could not find entry for table_uuid: {}, part: {}, condition_hash: {}",
            table_id,
            part_name,
            condition_hash);

        return {};
    }

}

void QueryConditionCache::writeMatchCounts(
    const UUID & table_id, const String & part_name, UInt64 condition_hash, const String & condition,
    const MarkMatchCounts & mark_match_counts, size_t marks_count, bool has_final_mark)
{
    if (table_id == UUIDHelpers::Nil || mark_match_counts.empty() || marks_count == 0)
        return;

    Key key = makeKey(table_id, part_name, condition_hash);
    auto entry = counts_cache.get(key);
    bool inserted = false;
    if (!entry)
    {
        std::lock_guard counts_size_lock(counts_size_mutex);
        /// Match counts are inserted only here, under `counts_size_mutex`: another writer may have inserted them meanwhile.
        entry = counts_cache.get(key);
        if (!entry)
        {
            if (CountsEntryWeight::forMarks(marks_count) > fitMatchCountsIntoFreeSpace())
                return;
            auto new_entry = std::make_shared<CountsEntry>(marks_count);
            FailPointInjection::pauseFailPoint(FailPoints::query_condition_cache_pause_before_caching_match_counts);
            std::tie(entry, inserted) = counts_cache.getOrSet(key, [&] { return new_entry; });
            /// A `MatchingMarks` entry inserted meanwhile may have seen no match counts and skipped this (see `write`).
            fitMatchCountsIntoFreeSpace();
        }
    }

    {
        std::lock_guard lock(entry->mutex);

        if (entry->match_counts.size() != marks_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The query condition cache match counts for part {} have {} marks instead of {}",
                part_name, entry->match_counts.size(), marks_count);

        for (const auto & [mark, count] : mark_match_counts)
            if (mark < marks_count && count < UNKNOWN_MATCH_COUNT)
                entry->match_counts[mark] = static_cast<UInt16>(count);

        /// The final mark has no rows.
        if (has_final_mark)
            entry->match_counts[marks_count - 1] = 0;
    }

    LOG_TEST(
        logger,
        "{} match counts for table_id: {}, part_name: {}, condition_hash: {}, condition: {}, marks_count: {}, counted marks: {}",
        inserted ? "Inserted" : "Updated",
        table_id,
        part_name,
        condition_hash,
        condition,
        marks_count,
        mark_match_counts.size());
}

std::optional<QueryConditionCache::MatchCounts> QueryConditionCache::readMatchCounts(const UUID & table_id, const String & part_name, UInt64 condition_hash)
{
    if (table_id == UUIDHelpers::Nil)
        return {};

    auto entry = counts_cache.get(makeKey(table_id, part_name, condition_hash));
    if (!entry)
        return {};

    std::shared_lock lock(entry->mutex);
    return entry->match_counts;
}

std::vector<QueryConditionCache::Cache::KeyMapped> QueryConditionCache::dump() const
{
    return cache.dump();
}

void QueryConditionCache::clear()
{
    cache.clear();
    counts_cache.clear();
}

void QueryConditionCache::setMaxSizeInBytes(size_t max_size_in_bytes)
{
    cache.setMaxSizeInBytes(max_size_in_bytes);

    std::lock_guard counts_size_lock(counts_size_mutex);
    fitMatchCountsIntoFreeSpace();
}

size_t QueryConditionCache::maxSizeInBytes() const
{
    return cache.maxSizeInBytes();
}

QueryConditionCache::Entry::Entry(size_t mark_count)
    : matching_marks(mark_count, true) /// by default, all marks potentially are potential matches, i.e. we can't skip them
{
}


#if defined(DEBUG_OR_SANITIZER_BUILD)
QueryConditionCache::Entry::Entry(
    size_t mark_count_,
    const UUID & table_id_,
    const String & part_name_,
    UInt64 condition_hash_,
    const String & condition_)
    : table_id(table_id_)
    , part_name(part_name_)
    , condition_hash(condition_hash_)
    , condition(condition_)
    , matching_marks(mark_count_, true)
        {}
#endif

}
