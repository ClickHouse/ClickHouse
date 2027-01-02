#include <cstddef>
#include <Formats/FormatSettings.h>
#include <Parsers/ASTInsertQuery.h>
#include <Interpreters/Context.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/WriteHelpers.h>
#include <Processors/Transforms/getSourceFromASTInsertQuery.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Storages/IStorage.h>
#include <Storages/ColumnsDescription.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <IO/CompressionMethod.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Core/CaseAwareBlockNameMap.h>
#include <Core/Settings.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/SchemaInferenceUtils.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/typeid_cast.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/AggregateFunctionStatesFromValuesInputFormat.h>
#include <Parsers/StorageID.h>
#include <Common/iota.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUtils.h>
#include <Poco/String.h>
#include <Parsers/ASTLiteral.h>

#include <base/unit.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <numeric>
#include <unordered_set>

namespace DB
{
namespace Setting
{
    extern const SettingsBool input_format_defaults_for_omitted_fields;
    extern const SettingsUInt64 input_format_max_bytes_to_read_for_schema_inference;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsString format;
    extern const SettingsString input_format;
    extern const SettingsSnappyMode snappy_mode;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int UNKNOWN_TYPE_OF_QUERY;
}

namespace
{

/// One step from a top-level sampled value down to a nested value, following the shape of the type
/// schema inference reported for the column — which is the structure the sample is parsed with, so a
/// path is a valid route through the parsed values as well as through the inferred type.
struct SampledValueStep
{
    enum class Kind
    {
        /// Every element of an array.
        ArrayElements,
        /// The single element at `index` of an array: a homogeneous `[...]` token, inferred as `Array`,
        /// read positionally into a `Tuple` destination.
        ArrayElement,
        TupleElement,
        MapValues,
    };

    Kind kind;
    size_t index = 0;
};

/// Whether every numeric value reached by following `path` (starting at `depth`) inside the sampled
/// value `value` is the boolean literal `0` or `1`. A value whose shape does not match its step (in
/// particular a `NULL`) carries no evidence and is not counted against the column.
bool sampledValueHoldsOnlyBoolLiterals(const Field & value, const VectorWithMemoryTracking<SampledValueStep> & path, size_t depth)
{
    if (depth == path.size())
    {
        switch (value.getType())
        {
            case Field::Types::UInt64:
                return value.safeGet<UInt64>() <= 1;
            case Field::Types::Int64:
            {
                const auto number = value.safeGet<Int64>();
                return number == 0 || number == 1;
            }
            case Field::Types::Float64:
            {
                /// A floating-point `1.0` is counted as a valid boolean literal even though the parser
                /// rejects it — the original literal is not recoverable from the parsed value — staying
                /// on the low-false-positive side.
                const auto number = value.safeGet<Float64>();
                return number == 0.0 || number == 1.0;
            }
            default:
                /// `NULL` and everything else: not evidence of a non-boolean value.
                return true;
        }
    }

    const auto & step = path[depth];
    switch (step.kind)
    {
        case SampledValueStep::Kind::ArrayElements:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            return std::ranges::all_of(
                value.safeGet<Array>(),
                [&](const Field & element) { return sampledValueHoldsOnlyBoolLiterals(element, path, depth + 1); });
        }
        case SampledValueStep::Kind::ArrayElement:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            const auto & array = value.safeGet<Array>();
            if (step.index >= array.size())
                return true;
            return sampledValueHoldsOnlyBoolLiterals(array[step.index], path, depth + 1);
        }
        case SampledValueStep::Kind::TupleElement:
        {
            if (value.getType() != Field::Types::Tuple)
                return true;
            const auto & tuple = value.safeGet<Tuple>();
            if (step.index >= tuple.size())
                return true;
            return sampledValueHoldsOnlyBoolLiterals(tuple[step.index], path, depth + 1);
        }
        case SampledValueStep::Kind::MapValues:
        {
            if (value.getType() != Field::Types::Map)
                return true;
            return std::ranges::all_of(
                value.safeGet<Map>(),
                [&](const Field & entry)
                {
                    /// Every entry of a `Map` value is a key / value pair.
                    if (entry.getType() != Field::Types::Tuple)
                        return true;
                    const auto & pair = entry.safeGet<Tuple>();
                    return pair.size() != 2 || sampledValueHoldsOnlyBoolLiterals(pair[1], path, depth + 1);
                });
        }
    }
}

/// Whether the sampled value reached by `path` is an array with exactly `size` elements. A value that
/// does not have the expected shape provides no evidence, so it is treated as compatible.
bool sampledValueIsArrayOfSize(const Field & value, const VectorWithMemoryTracking<SampledValueStep> & path, size_t depth, size_t size)
{
    if (depth == path.size())
        return value.getType() != Field::Types::Array || value.safeGet<Array>().size() == size;

    const auto & step = path[depth];
    switch (step.kind)
    {
        case SampledValueStep::Kind::ArrayElements:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            return std::ranges::all_of(
                value.safeGet<Array>(),
                [&](const Field & element) { return sampledValueIsArrayOfSize(element, path, depth + 1, size); });
        }
        case SampledValueStep::Kind::ArrayElement:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            const auto & array = value.safeGet<Array>();
            if (step.index >= array.size())
                return true;
            return sampledValueIsArrayOfSize(array[step.index], path, depth + 1, size);
        }
        case SampledValueStep::Kind::TupleElement:
        {
            if (value.getType() != Field::Types::Tuple)
                return true;
            const auto & tuple = value.safeGet<Tuple>();
            if (step.index >= tuple.size())
                return true;
            return sampledValueIsArrayOfSize(tuple[step.index], path, depth + 1, size);
        }
        case SampledValueStep::Kind::MapValues:
        {
            if (value.getType() != Field::Types::Map)
                return true;
            return std::ranges::all_of(
                value.safeGet<Map>(),
                [&](const Field & entry)
                {
                    if (entry.getType() != Field::Types::Tuple)
                        return true;
                    const auto & pair = entry.safeGet<Tuple>();
                    return pair.size() != 2 || sampledValueIsArrayOfSize(pair[1], path, depth + 1, size);
                });
        }
    }
}

/// Whether every `String` value reached by following `path` (starting at `depth`) inside the sampled
/// value `value` satisfies `predicate`. A value whose shape does not match its step, a `NULL`, and a
/// non-`String` value carry no evidence and are not counted against the column.
bool sampledStringValuesSatisfy(
    const Field & value,
    const VectorWithMemoryTracking<SampledValueStep> & path,
    size_t depth,
    const std::function<bool(const String &)> & predicate)
{
    if (depth == path.size())
    {
        if (value.getType() != Field::Types::String)
            return true;
        return predicate(value.safeGet<String>());
    }

    const auto & step = path[depth];
    switch (step.kind)
    {
        case SampledValueStep::Kind::ArrayElements:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            return std::ranges::all_of(
                value.safeGet<Array>(),
                [&](const Field & element) { return sampledStringValuesSatisfy(element, path, depth + 1, predicate); });
        }
        case SampledValueStep::Kind::ArrayElement:
        {
            if (value.getType() != Field::Types::Array)
                return true;
            const auto & array = value.safeGet<Array>();
            if (step.index >= array.size())
                return true;
            return sampledStringValuesSatisfy(array[step.index], path, depth + 1, predicate);
        }
        case SampledValueStep::Kind::TupleElement:
        {
            if (value.getType() != Field::Types::Tuple)
                return true;
            const auto & tuple = value.safeGet<Tuple>();
            if (step.index >= tuple.size())
                return true;
            return sampledStringValuesSatisfy(tuple[step.index], path, depth + 1, predicate);
        }
        case SampledValueStep::Kind::MapValues:
        {
            if (value.getType() != Field::Types::Map)
                return true;
            return std::ranges::all_of(
                value.safeGet<Map>(),
                [&](const Field & entry)
                {
                    if (entry.getType() != Field::Types::Tuple)
                        return true;
                    const auto & pair = entry.safeGet<Tuple>();
                    return pair.size() != 2 || sampledStringValuesSatisfy(pair[1], path, depth + 1, predicate);
                });
        }
    }
}

/// The sampled value with the surrounding spaces and tabs removed, or `std::nullopt` when it has none.
/// The flat-text parsers may skip them before a non-string field (`CSV` skips leading spaces and tabs
/// before every non-string destination even with `input_format_csv_trim_whitespaces` disabled), while
/// the replay under the inferred `String` type keeps them.
std::optional<String> trimSpacesAndTabsIfPadded(const String & text)
{
    const size_t begin = text.find_first_not_of(" \t");
    if (begin == String::npos)
        return String{};
    const size_t end = text.find_last_not_of(" \t");
    if (begin == 0 && end + 1 == text.size())
        return std::nullopt;
    return text.substr(begin, end + 1 - begin);
}

/// What is known about the actual sampled values behind a type being compared: how the numbers-from-
/// strings inference pass typed the same value, and where the value sits inside the sampled data.
/// Carried through the recursion into nested value types so the value-level rules keep working below
/// the top level.
struct SampledValueEvidence
{
    /// The counterpart of the compared inferred type in the numbers-from-strings inference pass, or
    /// `nullptr` when that pass is unavailable or typed the value with a different shape.
    DataTypePtr numbers_inferred_type;
    /// The top-level inferred column the compared value belongs to, and the path from that column's
    /// value down to it. Unset when the value cannot be located in the sample.
    std::optional<size_t> column_index;
    VectorWithMemoryTracking<SampledValueStep> path;
};

String getInsertDataSchemaMismatchDescriptionImpl(
    std::string_view data,
    const String & format_name,
    const Block & expected_header,
    const ContextPtr & context,
    std::optional<size_t> rows_reached_by_parser,
    bool data_is_truncated)
{
    if (data.empty())
        return {};

    if (format_name.empty() || !FormatFactory::instance().checkIfFormatHasSchemaReader(format_name))
        return {};

    auto format_settings = getFormatSettings(context);

    /// `schema_inference_hints` override the inferred types of the named columns, but the real parser
    /// does not use them to interpret the data. Keeping them would let a hint (e.g. `a Array(UInt8)`)
    /// manufacture the very mismatch being reported, so infer from the data alone.
    format_settings.schema_inference_hints.clear();

    /// Infer only from the rows the parser had reached, including the row whose parsing failed.
    /// Sampling the whole payload would let a row the parser never got to contaminate the diagnosis
    /// of an earlier failure — e.g. `TSV` rows `1\t1.5` and `2\ttext` into `(a UInt8, b UInt8)` fail
    /// on the first row, but the second one would widen the inferred type of `b` to `String` and turn
    /// a value-level error into a bogus structure mismatch.
    if (rows_reached_by_parser)
        format_settings.max_rows_to_read_for_schema_inference
            = std::min<UInt64>(format_settings.max_rows_to_read_for_schema_inference, *rows_reached_by_parser);

    /// Ask the format's own schema reader how the real parser identifies columns and validates types,
    /// so the comparison below follows the parser instead of a fixed heuristic. The defaults describe a
    /// positional, value-inferred format whose inferred schema describes what is parsed (the safe,
    /// low-false-positive interpretation) and are used only if the schema reader cannot be created.
    bool format_has_strict_order_of_columns = true;
    bool format_has_exact_types_from_data = false;
    bool format_validates_declared_types_by_name = false;
    UnorderedMapWithMemoryTracking<String, String> format_declared_type_names;
    bool format_schema_describes_parsed_data = true;
    bool format_allows_variable_number_of_columns = false;
    bool format_allows_fewer_columns_than_expected = false;
    bool format_reads_typed_json_value_tokens = false;
    bool format_reads_string_values_as_whole_text = false;
    bool format_reads_quoted_strings_into_nested_columns_as_whole_text = false;
    bool format_imports_nested_json_objects = false;
    bool format_reads_any_value_into_string_column = true;
    bool format_reads_quoted_text_values = false;
    bool format_maps_columns_by_name = false;
    bool format_honors_column_name_matching_mode = false;
    bool format_uses_case_insensitive_column_matching = false;
    NumericValueIntoIPv4Column format_numeric_into_ipv4 = NumericValueIntoIPv4Column::None;
    bool format_casts_string_source_columns = false;
    bool format_reads_numeric_into_bool = true;
    BoolValueIntoNumericColumn format_bool_value_into_numeric = BoolValueIntoNumericColumn::AllNumeric;
    bool format_stores_typed_numeric_values = false;
    bool format_reads_logical_date_time_values_as_numbers = false;
    bool format_reads_logical_date_time_values_into_any_integer_or_decimal = false;
    bool format_always_skips_unknown_fields = false;
    bool format_allows_missing_named_columns = true;
    bool format_read_rows_ahead_to_detect_header = false;
    bool format_validates_schema_as_metadata_by_exact_name = false;
    bool format_header_detection_agrees_with_parser = true;
    /// The row-based schema readers infer the types from the rows of the (text or binary) data itself,
    /// so the captured bytes bound the work of decoding the sample for them.
    bool format_has_row_based_schema_reader = true;
    try
    {
        auto probe_buffer = std::make_unique<ReadBufferFromMemory>(data.data(), data.size());
        auto schema_reader = FormatFactory::instance().getSchemaReader(format_name, *probe_buffer, context, format_settings);

        /// Some formats decide these properties from the data itself — the metadata-based `JSON*`
        /// formats behave differently depending on whether a `meta` section is present and on
        /// `input_format_json_validate_types_from_metadata`, and a plain `CSV` / `TSV` /
        /// `CustomSeparated` may auto-detect a header with column names and even type names in the
        /// data (`*_detect_header`) — so let the reader inspect the data first.
        try
        {
            schema_reader->readSchema();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// For every other format the properties below are constant, so it is Ok to read
            /// them even if this best-effort inspection of the data failed.
        }

        format_has_strict_order_of_columns = schema_reader->hasStrictOrderOfColumns();
        format_has_exact_types_from_data = schema_reader->hasExactTypesFromData();
        format_validates_declared_types_by_name = schema_reader->validatesDeclaredTypesByName();
        format_declared_type_names = schema_reader->getDeclaredTypeNames();
        format_schema_describes_parsed_data = schema_reader->schemaDescribesParsedData();
        format_allows_variable_number_of_columns = schema_reader->allowVariableNumberOfColumns();
        format_allows_fewer_columns_than_expected = schema_reader->allowsFewerColumnsThanExpected();
        format_reads_typed_json_value_tokens = schema_reader->readsTypedJSONValueTokens();
        format_reads_string_values_as_whole_text = schema_reader->readsStringValuesAsWholeText();
        format_reads_quoted_strings_into_nested_columns_as_whole_text
            = schema_reader->readsQuotedStringsIntoNestedColumnsAsWholeText();
        format_imports_nested_json_objects = schema_reader->importsNestedJSONObjects();
        format_reads_any_value_into_string_column = schema_reader->readsAnyValueIntoStringColumn();
        format_reads_quoted_text_values = schema_reader->readsQuotedTextValues();
        format_maps_columns_by_name = schema_reader->mapsColumnsByName();
        format_honors_column_name_matching_mode = schema_reader->honorsColumnNameMatchingMode();
        format_uses_case_insensitive_column_matching = schema_reader->usesCaseInsensitiveColumnMatching();
        format_numeric_into_ipv4 = schema_reader->readsNumericValueIntoIPv4Column();
        format_casts_string_source_columns = schema_reader->castsStringSourceColumns();
        format_reads_numeric_into_bool = schema_reader->readsNumericValueIntoBoolColumn();
        format_bool_value_into_numeric = schema_reader->readsBoolValueIntoNumericColumn();
        format_stores_typed_numeric_values = schema_reader->storesTypedNumericValues();
        format_reads_logical_date_time_values_as_numbers = schema_reader->readsLogicalDateTimeValuesAsNumbers();
        format_reads_logical_date_time_values_into_any_integer_or_decimal = schema_reader->readsLogicalDateTimeValuesIntoAnyIntegerOrDecimal();
        format_always_skips_unknown_fields = schema_reader->alwaysSkipsUnknownFields();
        format_allows_missing_named_columns = schema_reader->allowsMissingNamedColumns();
        format_read_rows_ahead_to_detect_header = schema_reader->readRowsAheadToDetectHeaderAndFoundNone();
        format_validates_schema_as_metadata_by_exact_name = schema_reader->validatesSchemaAsMetadataByExactName();
        format_has_row_based_schema_reader = dynamic_cast<const IIRowSchemaReader *>(&schema_reader->getUnderlyingSchemaReader()) != nullptr;
        try
        {
            format_header_detection_agrees_with_parser = schema_reader->headerDetectionAgreesWithParser(expected_header.getNames());
        }
        catch (...)
        {
            /// Unescaping the header fields failed, so the decisions cannot be compared: it is Ok to
            /// treat it as a disagreement, which omits the explanation.
            format_header_detection_agrees_with_parser = false;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Best-effort: keep the conservative defaults above; it is Ok to ignore the exception.
    }

    /// The header auto-detection of a plain `CSV` / `TSV` / `CustomSeparated` (`*_detect_header`) reads
    /// the first rows regardless of the row bound above and keeps their types when it decides that
    /// there is no header — so with `"1",x` and `"1",x,extra` the unreached second row would turn the
    /// failure in the first one into a bogus three-column mismatch. The reader has already decided that
    /// the first row is data, so disable the detection for the inference passes below, which then
    /// honor the row bound.
    if (rows_reached_by_parser && format_read_rows_ahead_to_detect_header)
    {
        format_settings.csv.try_detect_header = false;
        format_settings.tsv.try_detect_header = false;
        format_settings.custom.try_detect_header = false;
    }

    /// Some formats read a schema during inference that the real parser then ignores — the
    /// metadata-based `JSON*` formats with `input_format_json_validate_types_from_metadata` = 0 read a
    /// `meta` section that the parser discards, reading the data by value (and positionally for
    /// `JSONCompact`), and `SQLite` selects the expected columns by name and reads every value as text
    /// regardless of the declared column order and types. The inferred structure does not describe what is parsed there, so comparing
    /// against it would attach a misleading explanation to an unrelated value-level parse error.
    if (!format_schema_describes_parsed_data)
        return {};

    /// A plain `CSV` / `TSV` / `CustomSeparated` auto-detects a header (`*_detect_header`) by different
    /// rules in the schema reader and in the parser. E.g. with the destination `(s String, n UInt8)` and
    /// the rows `n,"1"` and `bar,1.5`, the reader takes the first row for column names because the next
    /// row has a number, while the parser reads it as data, since `{n, 1}` and `{s, n}` are not a subset
    /// of one another. The inferred schema then does not describe what was parsed, and comparing it
    /// against the destination would blame a structure mismatch for a value-level error.
    if (!format_header_detection_agrees_with_parser)
        return {};

    ColumnsDescription inferred_columns;
    try
    {
        /// Schema inference reorders the inferred columns to match the destination table for formats
        /// without a strict column order (e.g. `JSONEachRow`, `TSKV`), resolving the table through
        /// `context->getInsertionTable()` in the local `DatabaseCatalog`. On the `clickhouse-client`
        /// path the destination is a remote table that is not registered in the local catalog, so that
        /// lookup would throw and (via the catch below) suppress the whole diagnostic. We do not need
        /// that reordering here — the comparison below matches columns against `expected_header` by name
        /// for such formats — so run inference with the insertion table cleared to avoid the lookup.
        auto inference_context = Context::createCopy(context);
        inference_context->setInsertionTable(StorageID::createEmpty());

        auto buffer = std::make_unique<ReadBufferFromMemory>(data.data(), data.size());
        const ReadBuffer & inference_buffer = *buffer;
        SingleReadBufferIterator read_buffer_iterator(std::move(buffer));
        inferred_columns = readSchemaFromFormat(format_name, format_settings, read_buffer_iterator, inference_context);

        /// When the sample is a truncated prefix of the payload, inference treats the cut as the end of
        /// a row, so a row cut off by the capture bound could masquerade as a structure mismatch — e.g. a
        /// `TSV` row whose first field is longer than the bound looks like a single-column row. If
        /// inference stopped before the cut, every sampled row lies whole within the prefix and the
        /// result can be trusted; if it consumed the sample up to the cut, the last sampled row may be an
        /// artifact of the truncation, so do not risk a misleading explanation.
        if (data_is_truncated && inference_buffer.count() >= data.size())
            return {};
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// This is a best-effort diagnostic: if we cannot even infer the schema of the data, there
        /// is nothing useful to report, so it is Ok to ignore the exception.
        return {};
    }

    auto inferred = inferred_columns.getAll();
    /// With `aggregate_function_input_format` = 'value' or 'array', the format parses the values the
    /// aggregate functions take instead of their states (see `AggregateFunctionStatesFromValuesInputFormat`),
    /// so compare with the header the format actually parses.
    const auto header_to_parse
        = AggregateFunctionStatesFromValuesInputFormat::getHeaderToParse(expected_header, format_settings.aggregate_function_input_format);
    auto expected = (header_to_parse ? *header_to_parse : expected_header).getNamesAndTypesList();

    /// Best-effort: if inference produced no columns at all there is nothing useful to compare, so do
    /// not risk attaching a misleading explanation to an unrelated parse error.
    if (inferred.empty())
        return {};

    /// With `input_format_csv_deserialize_separate_columns_into_tuple` (the default), the `CSV`
    /// deserializer of a `Tuple` consumes one physical field per element, while schema inference
    /// reports each of those fields as a separate column. The inferred layout then does not line up
    /// with the logical columns of the destination, so a comparison would manufacture a mismatch for
    /// data that the parser accepts (e.g. `1,2,1.5` into `(a Tuple(UInt8, UInt8), n UInt8)`, failing
    /// only on `1.5`). Conversely, the same deserializer reads a whole tuple from one quoted field —
    /// always for a `Nullable(Tuple(...))` (`SerializationNullable::adjustCSVSettingsForNullableTuple`)
    /// and for any `Tuple` when the setting is disabled — while inference keeps that field as `String`
    /// (e.g. `"(1,2)",1.5` into `(a Nullable(Tuple(UInt8, UInt8)), n UInt8)`). Stay inconclusive for a
    /// `Tuple` destination in the formats that read fields with the `CSV` escaping rule.
    {
        /// Format names are case-insensitive (`FormatFactory` accepts `csv` as `CSV`).
        const String lower_format_name = Poco::toLower(format_name);
        bool format_reads_csv_fields = lower_format_name.starts_with("csv")
            || (lower_format_name.starts_with("customseparated") && format_settings.custom.escaping_rule == FormatSettings::EscapingRule::CSV)
            || (lower_format_name == "regexp" && format_settings.regexp.escaping_rule == FormatSettings::EscapingRule::CSV)
            /// The escaping rules of `Template` are given per field in the template itself.
            || lower_format_name.starts_with("template");
        if (format_reads_csv_fields
            && std::ranges::any_of(
                expected,
                [](const NameAndTypePair & column)
                {
                    const auto * tuple
                        = typeid_cast<const DataTypeTuple *>(removeNullable(recursiveRemoveLowCardinality(column.type)).get());
                    return tuple && !tuple->getElements().empty();
                }))
            return {};
    }

    /// Distinguish a genuinely non-numeric string from a quoted numeric string. Schema inference keeps a
    /// quoted numeric value (the JSON value `"1"`, the CSV field `"1"`, ...) as `String` by default, but
    /// the parser accepts it into a numeric column, so treating every inferred `String` as a mismatch for
    /// a numeric destination would attach a misleading explanation to an unrelated parse error (e.g.
    /// `{"ok": "1", "bad": 1.5}` into `(ok UInt8, bad UInt8)`, where only `bad` is invalid). Infer the
    /// schema a second time with number-from-string inference enabled — the same rule the parser follows
    /// when reading such a value — so a column whose type becomes numeric there is known to hold numeric
    /// content the parser accepts. Aligned by position with `inferred` (both are inferred from the same
    /// data with the same column detection, which the setting does not affect). The whole type of the
    /// column is kept, not just whether it is numeric, so the same evidence applies to the nested values
    /// of a structured column (e.g. the elements of an inferred `Array(String)`). If this best-effort
    /// second pass is unavailable, `numbers_inference_available` stays false and an inferred `String` is
    /// treated as compatible with a numeric destination, staying on the low-false-positive side.
    bool numbers_inference_available = false;
    VectorWithMemoryTracking<DataTypePtr> numbers_inferred_types(inferred.size());
    try
    {
        auto number_inference_settings = format_settings;
        number_inference_settings.csv.try_infer_numbers_from_strings = true;
        number_inference_settings.json.try_infer_numbers_from_strings = true;

        auto inference_context = Context::createCopy(context);
        inference_context->setInsertionTable(StorageID::createEmpty());

        auto buffer = std::make_unique<ReadBufferFromMemory>(data.data(), data.size());
        SingleReadBufferIterator read_buffer_iterator(std::move(buffer));
        auto inferred_with_numbers
            = readSchemaFromFormat(format_name, number_inference_settings, read_buffer_iterator, inference_context).getAll();

        if (inferred_with_numbers.size() == inferred.size())
        {
            numbers_inference_available = true;
            size_t index = 0;
            for (const auto & column : inferred_with_numbers)
            {
                numbers_inferred_types[index] = column.type;
                ++index;
            }
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Best-effort: without this second inference we simply do not flag an inferred `String` for a
        /// numeric destination, so it is Ok to ignore the exception here.
    }

    /// True when an inferred `String` is confirmed to hold genuinely non-numeric text: the same value is
    /// not numeric in the second inference above either (a quoted numeric string, which the parser accepts
    /// into a numeric column, becomes numeric there and is therefore not confirmed as text). Works at any
    /// nesting level, `numbers_inferred_type` being the counterpart of the compared inferred type.
    auto type_is_confirmed_text = [&](const DataTypePtr & numbers_inferred_type)
    {
        if (!numbers_inference_available || !numbers_inferred_type)
            return false;
        const WhichDataType which(removeNullable(recursiveRemoveLowCardinality(numbers_inferred_type)));
        return !(which.isInt() || which.isUInt() || which.isFloat());
    };

    /// The counterpart, in the numbers-from-strings inference pass, of the nested type reached by `step`.
    /// `nullptr` when that pass typed the value with a different shape, in which case the evidence simply
    /// does not apply below this point, keeping the comparison on the low-false-positive side. An inferred
    /// `Tuple` whose counterpart is an `Array` is an exception worth following: the second pass collapses a
    /// heterogeneous array token into an `Array` once its elements become homogeneous (e.g. `["1", 2]`), and
    /// then every element has that one nested type.
    auto nested_numbers_inferred_type = [](const DataTypePtr & type, const SampledValueStep & step) -> DataTypePtr
    {
        if (!type)
            return nullptr;
        const auto unwrapped = removeNullable(recursiveRemoveLowCardinality(type));
        const auto * array = typeid_cast<const DataTypeArray *>(unwrapped.get());
        switch (step.kind)
        {
            case SampledValueStep::Kind::ArrayElements:
                return array ? array->getNestedType() : nullptr;
            case SampledValueStep::Kind::ArrayElement:
            case SampledValueStep::Kind::TupleElement:
            {
                if (array)
                    return array->getNestedType();
                const auto * tuple = typeid_cast<const DataTypeTuple *>(unwrapped.get());
                if (tuple && step.index < tuple->getElements().size())
                    return tuple->getElements()[step.index];
                return nullptr;
            }
            case SampledValueStep::Kind::MapValues:
            {
                const auto * map = typeid_cast<const DataTypeMap *>(unwrapped.get());
                return map ? map->getValueType() : nullptr;
            }
        }
    };

    /// The evidence for a nested value one `step` below the value `evidence` describes.
    auto nested_evidence = [&](const SampledValueEvidence & evidence, const SampledValueStep & step)
    {
        SampledValueEvidence nested;
        nested.numbers_inferred_type = nested_numbers_inferred_type(evidence.numbers_inferred_type, step);
        if (evidence.column_index.has_value())
        {
            nested.column_index = evidence.column_index;
            nested.path = evidence.path;
            nested.path.push_back(step);
        }
        return nested;
    };

    /// The evidence for the value of the top-level inferred column `index`.
    auto top_level_evidence = [&](size_t index)
    {
        SampledValueEvidence evidence;
        if (index < numbers_inferred_types.size())
            evidence.numbers_inferred_type = numbers_inferred_types[index];
        evidence.column_index = index;
        return evidence;
    };

    /// A `Bool` destination is a special case among the integer-backed types: where the parser re-parses
    /// the field with the `Bool` deserializers, only the literal tokens `1` / `0` (and the word forms)
    /// are accepted, so `2` or `1.5` is a genuine structure mismatch — but schema inference widens both
    /// `1` and `2` to the same `Int64`, so the inferred type alone cannot tell a valid boolean column
    /// from an invalid one. Inspect the actual sampled values instead: lazily parse the sampled data
    /// once with the inferred structure (which is how the values were inferred, so this parse succeeds
    /// where inference did) and keep the parsed columns, so a value at any nesting level can be examined
    /// by following its path (the nested elements of a structured column are checked the same way as a
    /// top-level value). Best-effort like the second inference above: if the sample cannot be parsed, the
    /// answer stays unknown and the caller treats the column as compatible.
    ///
    /// Only the columns the evidence is needed for are decoded where the format can read a subset of
    /// the columns (the columnar formats, which select the requested columns by name): a compressed
    /// file can hold a large value in a column the failed insert never read, and decoding it only to
    /// explain the error would cost far more than the insert itself. The decoded sample is also bounded
    /// in size; when the bound is exceeded the answer stays unknown.
    struct SampledColumn
    {
        ColumnPtr column;
        size_t rows = 0;
    };
    /// The row-based formats are excluded: their sample is bounded by the captured bytes anyway, and
    /// some of them reject a field that is missing from the requested header.
    const bool sample_reads_subset_of_columns = !format_has_row_based_schema_reader && [&]
    {
        try
        {
            return FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(format_name, context, format_settings);
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Best-effort: decode the whole sample like for the other formats; it is Ok to ignore the exception.
            return false;
        }
    }();
    const size_t max_sample_decoded_bytes = std::max<size_t>(data.size() * 4, 1 << 20);
    VectorWithMemoryTracking<std::optional<SampledColumn>> sampled_columns_cache(inferred.size());
    bool whole_sample_scanned = false;

    /// Parse the sample for the inferred columns `indices` and store the result in `sampled_columns_cache`.
    auto scan_sample = [&](const VectorWithMemoryTracking<size_t> & indices)
    {
        for (size_t index : indices)
            sampled_columns_cache[index].emplace();

        MutableColumns columns;
        size_t rows = 0;
        try
        {
            Block header;
            for (size_t index : indices)
            {
                const auto & column = *std::next(inferred.begin(), index);
                /// With `schema_inference_make_columns_nullable = 0` a JSON `null` is inferred as a
                /// plain `String`, and `input_format_null_as_default` would replay it as an empty
                /// string, indistinguishable from a real `""` token. Parse the sample into `Nullable`
                /// types so that a `null` stays a `NULL` and is recognized as an inference placeholder.
                DataTypePtr type = column.type;
                if (format_reads_typed_json_value_tokens)
                    if (auto nullable_type = makeNullableRecursively(type, format_settings))
                        type = nullable_type;
                header.insert(ColumnWithTypeAndName(type, column.name));
            }
            columns = header.cloneEmptyColumns();

            /// The insertion table is cleared for the same reason as in the schema inference above.
            auto parse_context = Context::createCopy(context);
            parse_context->setInsertionTable(StorageID::createEmpty());

            /// Parse the sample with a single thread. `ParallelParsingInputFormat` parses whole
            /// segments ahead of the reader, so a malformed later row can make the pipeline throw
            /// before the rows this scan is interested in are handed out — which rows survive then
            /// depends on the thread scheduling, making the diagnostic nondeterministic. The sample
            /// is bounded by the schema-inference row limit, so there is nothing to parallelize.
            parse_context->setSetting("input_format_parallel_parsing", false);
            parse_context->setSetting("max_parsing_threads", 1);
            /// The replay is diagnostic only, so it must not have side effects: with
            /// `input_format_record_errors_file_path` set, `FormatFactory::getInput` would install an
            /// `InputFormatErrorsLogger`, which opens a new errors file next to the one of the insert.
            parse_context->setSetting("input_format_record_errors_file_path", String{});

            auto buffer = std::make_unique<ReadBufferFromMemory>(data.data(), data.size());
            /// Make the input format return no more than the schema-inference sample in its
            /// first block. Limiting only the copy-out loop below is too late: a row input
            /// format can parse a whole `DEFAULT_BLOCK_SIZE` block before `executor.pull`
            /// returns it, including a later malformed row that schema inference did not see.
            const size_t max_sample_block_size = format_settings.max_rows_to_read_for_schema_inference;
            /// The columns that are not requested are skipped rather than reported as unknown.
            FormatSettings sample_format_settings = format_settings;
            if (sample_reads_subset_of_columns)
                sample_format_settings.skip_unknown_fields = true;
            auto input = parse_context->getInputFormat(format_name, *buffer, header, max_sample_block_size, sample_format_settings);
            QueryPipeline pipeline(std::move(input));
            PullingPipelineExecutor executor(pipeline);

            /// Inspect only the rows schema inference looked at (already clamped above to the rows
            /// the parser had reached), so a value in a row the parser never got to cannot
            /// contaminate the diagnosis of an earlier failure.
            Block block;
            while (rows < format_settings.max_rows_to_read_for_schema_inference && executor.pull(block))
            {
                const size_t rows_to_scan = std::min<size_t>(
                    block.rows(), format_settings.max_rows_to_read_for_schema_inference - rows);
                size_t decoded_bytes = 0;
                for (size_t i = 0; i < block.columns() && i < columns.size(); ++i)
                {
                    columns[i]->insertRangeFrom(*block.getByPosition(i).column, 0, rows_to_scan);
                    decoded_bytes += columns[i]->allocatedBytes();
                }
                rows += rows_to_scan;
                if (decoded_bytes > max_sample_decoded_bytes)
                {
                    rows = 0;
                    break;
                }
            }
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Best-effort: the rows read before the failure (e.g. a row truncated by the sampling
            /// byte bound) are still valid evidence, and without any the answer simply stays
            /// unknown, so it is Ok to ignore the exception here.
        }

        /// A failure in the middle of a block can leave the columns with different sizes; keep the
        /// rows that are present in all of them.
        if (columns.size() == indices.size())
            for (const auto & column : columns)
                rows = std::min(rows, column->size());
        else
            rows = 0;

        if (rows)
            for (size_t i = 0; i < indices.size(); ++i)
                sampled_columns_cache[indices[i]] = SampledColumn{std::move(columns[i]), rows};
    };

    /// The sampled values of the inferred column `column_index`, parsed lazily, or `nullopt` when the
    /// sample is unavailable.
    auto get_sampled_column = [&](size_t column_index) -> std::optional<SampledColumn>
    {
        if (column_index >= sampled_columns_cache.size())
            return std::nullopt;
        if (!sampled_columns_cache[column_index])
        {
            if (sample_reads_subset_of_columns)
            {
                scan_sample({column_index});
            }
            else if (!whole_sample_scanned)
            {
                whole_sample_scanned = true;
                VectorWithMemoryTracking<size_t> all_indices(inferred.size());
                iota(all_indices.data(), all_indices.size(), size_t(0));
                scan_sample(all_indices);
            }
        }
        const auto & sampled = sampled_columns_cache[column_index];
        if (!sampled || !sampled->rows)
            return std::nullopt;
        return sampled;
    };

    auto sampled_values_hold_only_bool_literals
        = [&](size_t column_index, const VectorWithMemoryTracking<SampledValueStep> & path) -> std::optional<bool>
    {
        auto sampled = get_sampled_column(column_index);
        if (!sampled)
            return std::nullopt;

        const auto & column = *sampled->column;
        for (size_t row = 0; row < sampled->rows; ++row)
            if (!sampledValueHoldsOnlyBoolLiterals(column[row], path, 0))
                return false;
        return true;
    };

    /// Whether every sampled `String` value reached by `path` satisfies `predicate`. Used for the formats
    /// that cast a decoded source `String` column to the destination type, where the numbers-from-strings
    /// inference pass carries no evidence: it re-reads the same typed `String` column no matter how the
    /// setting is set. `std::nullopt` when the sample is unavailable, in which case the caller stays on
    /// the low-false-positive side and treats the column as compatible.
    auto sampled_string_values_satisfy
        = [&](size_t column_index,
              const VectorWithMemoryTracking<SampledValueStep> & path,
              const std::function<bool(const String &)> & predicate) -> std::optional<bool>
    {
        auto sampled = get_sampled_column(column_index);
        if (!sampled)
            return std::nullopt;

        const auto & column = *sampled->column;
        for (size_t row = 0; row < sampled->rows; ++row)
            if (!sampledStringValuesSatisfy(column[row], path, 0, predicate))
                return false;
        return true;
    };

    /// Whether every sampled `String` value reached by `path` is a valid text representation of
    /// `destination`. `castColumn` of a `String` source column reads the value with the whole-text
    /// deserializer of the destination type, so this mirrors what the cast-on-read formats really do:
    /// a numeric destination accepts exactly the text its own parser accepts (`-1` or `1.5` is valid
    /// text for a `Float64` column but not for a `UInt8` one), and `Bool` and the nested types
    /// (`Array`, `Tuple`, `Map`) accept their usual text form (`true`, `[1,2]`, ...). The caller
    /// passes a destination that keeps the `Nullable` wrapper where the cast does (the generic
    /// serialization-based conversions), so the `NULL` literal is accepted there too.
    auto sampled_string_values_are_valid_text_for
        = [&](size_t column_index, const VectorWithMemoryTracking<SampledValueStep> & path, const DataTypePtr & destination)
        -> std::optional<bool>
    {
        auto serialization = destination->getDefaultSerialization();
        return sampled_string_values_satisfy(
            column_index,
            path,
            [&](const String & text)
            {
                auto column = destination->createColumn();
                ReadBufferFromString buffer(text);
                return serialization->tryDeserializeWholeText(*column, buffer, format_settings);
            });
    };

    /// Schema inference represents a homogeneous JSON array as `Array(T)`, losing its arity, while
    /// the JSON tuple parser requires one value per destination element. Use the parsed sample to
    /// recover that arity before reporting a tuple-shape mismatch.
    auto sampled_values_are_arrays_of_size
        = [&](size_t column_index, const VectorWithMemoryTracking<SampledValueStep> & path, size_t size) -> std::optional<bool>
    {
        auto sampled = get_sampled_column(column_index);
        if (!sampled)
            return std::nullopt;

        const auto & column = *sampled->column;
        for (size_t row = 0; row < sampled->rows; ++row)
            if (!sampledValueIsArrayOfSize(column[row], path, 0, size))
                return false;
        return true;
    };

    /// Compare structurally with a deliberately loose notion of compatibility. Schema inference widens
    /// types on purpose — numbers become broad types such as `Int64` / `UInt64` / `Float64`, and it does
    /// not reconstruct wrappers such as `Nullable`, `LowCardinality` or `Enum` — so comparing type names
    /// exactly would report a "mismatch" for many inputs that are in fact perfectly insertable (e.g. into
    /// `UInt8`, `Float32` or `LowCardinality(String)` columns). To avoid attaching a misleading
    /// explanation to an unrelated parse error, we treat a column as mismatched only when the inferred
    /// and expected types have no common supertype at all (e.g. a `String` inferred for a numeric column):
    /// a strong, low-false-positive signal that the data really has a different shape than the query expects.
    /// A `std::function` (rather than `auto`) so the structured-token rule below can recurse into the
    /// nested value types with the same loose notion of compatibility. `evidence` describes what is known
    /// about the actual values behind the compared inferred type — how the numbers-from-strings inference
    /// pass typed them and where they sit in the sample — so that the value-level rules below (a `String`
    /// confirmed to be non-numeric text, a numeric value into a `Bool` destination) work at every nesting
    /// level; the recursive calls narrow it to the nested value instead of dropping it.
    /// Schema inference substitutes `String` for a type it could not complete: a value that is `NULL`
    /// in every sampled row, and an empty JSON object, become `String` / `Nullable(String)`
    /// (`input_format_json_infer_incomplete_types_as_strings`, the default type of the text formats).
    /// Whether every sampled value behind `evidence` is such a placeholder (`NULL` or `{}`) rather than
    /// a string token; false when the sample is unavailable.
    auto sampled_values_are_inference_placeholders = [&](const SampledValueEvidence & evidence)
    {
        return evidence.column_index
            && sampled_string_values_satisfy(
                   *evidence.column_index,
                   evidence.path,
                   [](const String & value)
                   {
                       String text = value;
                       std::erase_if(text, isWhitespaceASCII);
                       return text == "{}";
                   })
                   .value_or(false);
    };

    /// The names of the inferred columns by `SampledValueEvidence::column_index`.
    const Names inferred_names = inferred.getNames();

    std::function<bool(const DataTypePtr &, const DataTypePtr &, const SampledValueEvidence &)> types_are_compatible
        = [&](const DataTypePtr & inferred_type, const DataTypePtr & expected_type, const SampledValueEvidence & evidence) -> bool
    {
        /// The -WithNamesAndTypes parser compares the declared type name with the name of the destination
        /// type, so types that compare equal but have different names (`Bool` and `UInt8`) are a real
        /// mismatch there. Check this before the general equality shortcut. The parser compares the
        /// original declared text, so an alias (`Boolean` for a `Bool` column) is a mismatch as well,
        /// even though the inferred type is canonicalized to the same name; use that text when known.
        if (format_validates_declared_types_by_name)
        {
            if (evidence.column_index && evidence.path.empty() && *evidence.column_index < inferred_names.size())
            {
                if (auto it = format_declared_type_names.find(inferred_names[*evidence.column_index]);
                    it != format_declared_type_names.end())
                    return it->second == expected_type->getName();
            }
            return inferred_type->getName() == expected_type->getName();
        }

        if (inferred_type->equals(*expected_type))
            return true;

        /// Self-describing formats (the -WithNamesAndTypes family) carry the declared types in the data,
        /// and the parser validates them against the destination exactly, so any difference is a real
        /// structure mismatch. The loose, supertype-based rule below only makes sense when the types are
        /// inferred (and widened) from the data values.
        if (format_has_exact_types_from_data)
            return false;

        const auto inferred_unwrapped = removeNullable(recursiveRemoveLowCardinality(inferred_type));
        const auto expected_unwrapped = removeNullable(recursiveRemoveLowCardinality(expected_type));
        const WhichDataType which_inferred(inferred_unwrapped);
        const WhichDataType which_expected(expected_unwrapped);

        /// A `Dynamic` / `Variant` on either side makes the comparison inconclusive: an expected
        /// `Dynamic` / `Variant` column accepts values of many shapes, and an inferred `Dynamic` /
        /// `Variant` (e.g. schema inference turns a JSON array with elements of different types into
        /// `Array(Dynamic)`) means the actual value types are unknown at the type level. Treat both as
        /// compatible rather than risk a misleading explanation.
        if (which_inferred.isDynamic() || which_inferred.isVariant() || which_expected.isDynamic() || which_expected.isVariant())
            return true;

        /// A `QBit` column is read from the text form of an array (`SerializationQBit` parses `[1, 2]`),
        /// and `castColumn` converts between `QBit` and `Array` in both directions. Whether the value fits
        /// depends on the number of its elements, which is unknown at the type level, so the comparison
        /// is inconclusive.
        if (which_inferred.isQBit() || which_expected.isQBit())
            return true;

        /// `castColumn` converts a geometry into the matching multi-geometry (`Point` -> `MultiPoint`,
        /// `LineString` -> `MultiLineString`, `Polygon` -> `MultiPolygon`), although these types share
        /// no least supertype.
        if (format_casts_string_source_columns && inferred_unwrapped->getCustomName() && expected_unwrapped->getCustomName())
        {
            const String inferred_geometry = inferred_unwrapped->getCustomName()->getName();
            const String expected_geometry = expected_unwrapped->getCustomName()->getName();
            if ((inferred_geometry == "Point" && expected_geometry == "MultiPoint")
                || (inferred_geometry == "LineString" && expected_geometry == "MultiLineString")
                || (inferred_geometry == "Polygon" && expected_geometry == "MultiPolygon"))
                return true;
        }

        /// `Avro` infers a logical `date` / `timestamp-*` as `Date32` / `DateTime64`, but the value is
        /// physically an `int` / `long`, which `AvroDeserializer` reads with `insertNumber` into every
        /// column that function supports (see `readsLogicalDateTimeValuesAsNumbers`), e.g. a `date` into
        /// a `UInt8` column. `XLSX` / `XLS` infer a date-formatted cell the same way, while the cell
        /// holds the serial number that the parser stores into a numeric column, including the wide
        /// integers and `Decimal128` / `Decimal256` (see `readsLogicalDateTimeValuesIntoAnyIntegerOrDecimal`),
        /// which `Avro` does not support. Such a pair shares no
        /// supertype, so without this rule it would be reported as a mismatch for a valid field.
        if (format_reads_logical_date_time_values_as_numbers && (which_inferred.isDate32() || which_inferred.isDateTime64())
            && (which_expected.isNativeInt() || which_expected.isNativeUInt() || which_expected.isFloat()
                || which_expected.isDateOrDate32() || which_expected.isDateTime() || which_expected.isDateTime64()
                || which_expected.isDecimal32() || which_expected.isDecimal64() || which_expected.isIPv4()
                || (format_reads_logical_date_time_values_into_any_integer_or_decimal && which_expected.isIntegerOrDecimal())))
            return true;

        const bool inferred_is_numeric = which_inferred.isInt() || which_inferred.isUInt() || which_inferred.isFloat();
        const bool expected_is_nested = which_expected.isArray() || which_expected.isTuple() || which_expected.isMap();

        /// A bare numeric token really is a structure mismatch for a few scalar destinations whose text /
        /// JSON deserializers require a (quoted) string and reject a number in every format — `UUID`, `IPv4`
        /// and `IPv6` (e.g. `{"u": 1}` into `(u UUID)`). This is checked before the supertype rule below
        /// because `IPv4` is backed by a `UInt32` and does share a least supertype with a widened numeric
        /// type, so the supertype rule would otherwise wrongly treat it as compatible. The binary formats
        /// that store typed values are an exception for `IPv4`: `BSONEachRow` reads a BSON `Int32` (and
        /// only that: an inferred `Int64` or `Float64` stays a mismatch), `MsgPack` and `Avro` read an
        /// integer straight into the `UInt32`-backed `IPv4` column, the formats that cast a decoded
        /// source column to the requested type — the columnar `Parquet` / `Arrow` always, `Native`
        /// under `input_format_native_allow_types_conversion` — accept an unsigned integer column there
        /// (a signed or floating-point one fails the `CAST`), and `ORC` accepts an `Int32` column through
        /// its explicit `Int32` -> `IPv4` path (`format_numeric_into_ipv4`), so such a numeric value
        /// is valid there and flagging it would be a false positive. Those cast-on-read formats also
        /// convert a `UInt128` source column into `IPv6` (`convertFromUInt128toIPv6`), so an inferred
        /// `UInt128` is valid for an `IPv6` destination there; any other numeric type still fails the
        /// `CAST` into `IPv6`, and `UUID` always requires binary data of the exact size, so those stay
        /// a mismatch. `FixedString` also rejects a bare number, but only in the typed-token
        /// JSON formats (`SerializationFixedString::deserializeTextJSON` requires a quoted string,
        /// regardless of the `input_format_json_read_numbers_as_strings` setting, which covers only the
        /// plain `String` destination) and in the binary formats that store typed values (`MsgPack`
        /// routes a `FixedString` column only through its string / binary insertion path, and its
        /// integer path has no `FixedString` arm; `BSONEachRow` reads a `FixedString` column only from
        /// the string / binary BSON tags and rejects the numeric ones); `TSV` / `CSV` read the raw
        /// field verbatim into a `FixedString` column, so a number is accepted there and flagging it
        /// would be a false positive.
        ///
        /// A format that reads every field with the quoted-text deserializer (`MySQLDump`, see
        /// `readsQuotedTextValues`) rejects a bare number in every destination whose `deserializeTextQuoted`
        /// requires an opening quote — additionally `String`, `FixedString`, `Date` / `Date32` and `Enum`
        /// (while `DateTime` / `DateTime64` read it as a Unix timestamp and `Decimal` / `Time` / `Time64`
        /// read the number itself, so those stay compatible).
        if (inferred_is_numeric
            && (which_expected.isUUID()
                || (which_expected.isIPv6()
                    && !(format_numeric_into_ipv4 == NumericValueIntoIPv4Column::UnsignedIntegerOnly && which_inferred.isUInt128()))
                || (which_expected.isIPv4()
                    && !(format_numeric_into_ipv4 == NumericValueIntoIPv4Column::AnyNumeric
                         || (format_numeric_into_ipv4 == NumericValueIntoIPv4Column::Int32Only && which_inferred.isInt32())
                         || (format_numeric_into_ipv4 == NumericValueIntoIPv4Column::UnsignedIntegerOnly
                             && (which_inferred.isUInt8() || which_inferred.isUInt16() || which_inferred.isUInt32()
                                 || which_inferred.isUInt64()))))
                || ((format_reads_typed_json_value_tokens || format_stores_typed_numeric_values) && which_expected.isFixedString())
                || (format_reads_quoted_text_values
                    && (which_expected.isString() || which_expected.isFixedString() || which_expected.isDateOrDate32()
                        || which_expected.isEnum()))))
            return false;

        /// The mirror image of the "inferred `String`" rule below: a `String` destination accepts values
        /// that schema inference widened to a richer type — but only where the parser actually reads the
        /// raw field into the `String` column. The flat-text parsers do it for every field —
        /// `SerializationString::deserializeText*` for `TSV` / `CSV` takes the raw field verbatim — so
        /// there an inferred non-`String` type going into a `String` destination is never a structure
        /// mismatch (e.g. `1\t1.5` into `(s String, n UInt8)`, where only `n` is invalid). The
        /// typed-token JSON formats accept a bare number / boolean / array / object token into a `String`
        /// column only under the corresponding `input_format_json_read_*_as_strings` setting (all enabled
        /// by default), so for them the inferred token type is a genuine structure mismatch exactly when
        /// the respective setting is disabled. Formats that store typed values (`BSONEachRow`, `MsgPack`)
        /// reject a non-string value for a `String` column outright, so for them any inferred non-`String`
        /// type is a genuine structure mismatch. The quoted-text formats (`readsQuotedTextValues`)
        /// accept a `String` value only when the token was actually quoted: an unquoted bracket or
        /// word token — the only thing the `Quoted` escaping rule's inference can have derived an
        /// `Array` / `Tuple` / `Map` / `Bool` from (`readQuotedFieldInto` tokenizes those forms, and
        /// `tryInferString` maps a quoted token only to `String` or a date / datetime) — is rejected
        /// by `SerializationString::deserializeTextQuoted`, which requires an opening quote, so those
        /// inferred types are a genuine structure mismatch there (e.g. `[1,2]|1.5` into
        /// `(s String, n UInt8)` for `CustomSeparated` with `format_custom_escaping_rule = 'Quoted'`,
        /// where `s` itself fails to parse; a bare number is handled by the quoted-text arm of the
        /// numeric rule above). An inferred `Nothing` (a column of `NULL` literals) stays inconclusive:
        /// with `input_format_null_as_default` (on by default) the quoted-text parser reads `NULL`
        /// into a plain `String` column as the default value. Anything else inferred (a date, a
        /// `UUID`, ... — necessarily inferred from a quoted string token) is read into a `String`
        /// column verbatim in every format, including the quoted-text ones. An inferred `FixedString`
        /// in the formats that store typed values is a BSON `ObjectId`, which `readAndInsertString`
        /// reads into a `String` column like a BSON string.
        if (which_expected.isString())
        {
            if (format_reads_typed_json_value_tokens)
            {
                if (isBool(inferred_unwrapped))
                    return format_settings.json.read_bools_as_strings;
                if (inferred_is_numeric)
                    return format_settings.json.read_numbers_as_strings;
                /// An unnamed `Tuple` is inferred from an array token with elements of different types,
                /// and a named one from an object token.
                const auto * inferred_tuple = typeid_cast<const DataTypeTuple *>(inferred_unwrapped.get());
                if (which_inferred.isArray() || (inferred_tuple && !inferred_tuple->hasExplicitNames()))
                    return format_settings.json.read_arrays_as_strings;
                if (inferred_tuple || which_inferred.isMap() || which_inferred.isObject())
                    return format_settings.json.read_objects_as_strings;
                return true;
            }
            if (format_reads_quoted_text_values
                && (which_inferred.isArray() || which_inferred.isTuple() || which_inferred.isMap()
                    || isBool(inferred_unwrapped)))
                return false;
            return format_reads_any_value_into_string_column || which_inferred.isString() || which_inferred.isFixedString();
        }

        /// The binary formats that store typed values (`BSONEachRow`, `MsgPack`) keep the on-wire
        /// numeric kind, and their parsers do not convert it across the integer / floating-point
        /// family boundary: a stored double is accepted only into a `Float*` column
        /// (`BSONEachRowRowInputFormat::readAndInsertDouble`, `MsgPackRowInputFormat::insertFloat64`
        /// reject everything else — `UInt8`, `DateTime`, `Enum`, `Decimal`, ...), and a stored
        /// integer is rejected for a `Float*` column in turn. So there — unlike in the text / JSON
        /// formats the supertype rule below is written for, where any numeric token is re-parsed by
        /// the destination's deserializer — an inferred floating-point type is a reliable structure
        /// mismatch for every non-floating-point destination and vice versa. Checked before the
        /// supertype rule, which would otherwise wrongly treat e.g. `Float64` into `UInt8` as
        /// compatible. Integer-to-integer (and integer into the other integer-backed destinations —
        /// dates, `Enum`, ...) stays with the loose rules below: those parsers accept any stored
        /// integer kind there.
        if (format_stores_typed_numeric_values && inferred_is_numeric)
        {
            if (which_inferred.isFloat())
                return which_expected.isFloat();
            if (which_expected.isFloat())
                return false;
        }

        /// A numeric value into a `Bool` destination. Where the parser re-parses the field with the
        /// `Bool` deserializers — the typed-token JSON formats (`SerializationBool::deserializeTextJSON`
        /// accepts only `true` / `false` and `1` / `0`) and the flat-text formats (which additionally
        /// honor `bool_true_representation` / `bool_false_representation`, so the check applies only
        /// when those hold their default word forms and thus cannot legitimize another numeric literal)
        /// — a numeric value other than `0` / `1` is a genuine structure mismatch, but the widened
        /// inferred type (`Int64` for both `1` and `2`) cannot tell them apart, so the sampled values
        /// of the column are inspected instead. Checked before the supertype rule, which would
        /// otherwise wrongly treat e.g. an `Int64` holding `2` as compatible with the `UInt8`-backed
        /// `Bool`. When the values are unavailable (or the format reads numeric values by value into
        /// the `UInt8`-backed column — see `readsNumericValueIntoBoolColumn`), stay compatible.
        if (inferred_is_numeric && isBool(expected_unwrapped))
        {
            const bool parser_accepts_only_bool_literal_tokens = format_reads_typed_json_value_tokens
                || (!format_reads_numeric_into_bool && format_settings.bool_true_representation == "true"
                    && format_settings.bool_false_representation == "false");
            if (parser_accepts_only_bool_literal_tokens && evidence.column_index)
            {
                if (const auto holds_only_bool_literals
                    = sampled_values_hold_only_bool_literals(*evidence.column_index, evidence.path))
                    return *holds_only_bool_literals;
            }
            return true;
        }

        /// A `Bool` value into a non-`Bool` destination. `WhichDataType` sees the `UInt8`-backed
        /// `Bool` as a generic unsigned integer, so without a dedicated rule an inferred `Bool` would
        /// fall through to the numeric rules (and the supertype rule below sees a plain `UInt8`) —
        /// but the parsers accept a `true` / `false` token in far fewer destinations than a numeric
        /// token. The typed-token JSON parsers read it into a numeric column only under
        /// `input_format_json_read_bools_as_numbers`, except for the `UInt8` / `Int8` columns, which
        /// accept it always (`SerializationNumber<T>::deserializeTextJSON`); every other scalar
        /// destination rejects it — the `DateTime*` / `Date*` / `Decimal` / `Enum` / ... JSON
        /// deserializers have no bool-token path (a `String` destination follows
        /// `input_format_json_read_bools_as_strings` and is decided by the dedicated branch above,
        /// and a `JSON` destination accepts an arbitrary token). The formats that re-parse the raw
        /// field with the destination's text deserializer reject the bare word for every numeric
        /// column — the numeric readers parse no word forms and have no `UInt8` special case
        /// (`readsBoolValueIntoNumericColumn`, `None` for `TSV` / `CSV` / `TSKV` / `Form` /
        /// `MySQLDump` and the configurable-escaping formats under a non-`JSON` rule). Their
        /// non-numeric destinations stay inconclusive — e.g. an `Enum` whose value names include the
        /// word (`Enum8('true' = 1, ...)`) reads it fine — as does everything about the formats that
        /// convert values to the destination type (`Values` retries the literal as an expression and
        /// converts it like `CAST` does), so only a nested destination is flagged for them, as for
        /// any numeric token.
        if (isBool(inferred_unwrapped) && !isBool(expected_unwrapped))
        {
            if (format_reads_typed_json_value_tokens)
            {
                if (which_expected.isUInt8() || which_expected.isInt8())
                    return true;
                if (which_expected.isInt() || which_expected.isUInt() || which_expected.isFloat())
                    return format_settings.json.read_bools_as_numbers;
                return which_expected.isObject();
            }
            /// With custom `bool_true_representation` / `bool_false_representation` (e.g. `1` / `0`),
            /// the flat-text inference reads those tokens as `Bool` although they may be valid numbers
            /// for the numeric destination, so the inferred `Bool` is no evidence of a word token there.
            if (format_bool_value_into_numeric == BoolValueIntoNumericColumn::None
                && (which_expected.isInt() || which_expected.isUInt() || which_expected.isFloat()))
                return format_settings.bool_true_representation != "true" || format_settings.bool_false_representation != "false";
            if (format_bool_value_into_numeric == BoolValueIntoNumericColumn::IntegerBacked)
            {
                switch (expected_unwrapped->getTypeId())
                {
                    case TypeIndex::Enum8:
                    case TypeIndex::Int8:
                    case TypeIndex::UInt8:
                    case TypeIndex::Enum16:
                    case TypeIndex::Int16:
                    case TypeIndex::Date:
                    case TypeIndex::UInt16:
                    case TypeIndex::Date32:
                    case TypeIndex::Int32:
                    case TypeIndex::DateTime:
                    case TypeIndex::UInt32:
                    case TypeIndex::Int64:
                    case TypeIndex::UInt64:
                        return true;
                    default:
                        return false;
                }
            }
            return !expected_is_nested;
        }

        /// The typed-token JSON parsers accept a structured token into more destinations than the
        /// canonical type schema inference reports for it. Inference turns a homogeneous JSON array
        /// into `Array(...)` (`transformTuplesWithEqualNestedTypesToArrays`) and, with
        /// `input_format_json_try_infer_named_tuples_from_objects` enabled (the default), a JSON
        /// object into a named `Tuple` — while the parser still reads the same `[...]` token into an
        /// unnamed `Tuple` positionally (`SerializationTuple::deserializeTextJSONImpl`) and the same
        /// `{...}` token into a `Map` (`SerializationMap::deserializeTextJSON`) or a named `Tuple`
        /// (matching keys to element names). So a structured inferred type is not a reliable mismatch
        /// for such a destination as long as the nested value types are themselves compatible under
        /// the same loose rules, checked recursively. A nested value is a plain token again, so the
        /// value-level rules apply to it as well: the recursion narrows the evidence about the sampled
        /// values (`nested_evidence`) to the nested value instead of dropping it, so a nested `String`
        /// holding genuine text and a nested numeric value that is not a boolean literal are reported
        /// for a numeric / `Bool` element destination just like a top-level one.
        if (format_reads_typed_json_value_tokens)
        {
            const auto * inferred_tuple = typeid_cast<const DataTypeTuple *>(inferred_unwrapped.get());
            const auto * expected_tuple = typeid_cast<const DataTypeTuple *>(expected_unwrapped.get());
            const auto * inferred_array = typeid_cast<const DataTypeArray *>(inferred_unwrapped.get());
            const auto * expected_array = typeid_cast<const DataTypeArray *>(expected_unwrapped.get());
            const auto * inferred_map = typeid_cast<const DataTypeMap *>(inferred_unwrapped.get());
            const auto * expected_map = typeid_cast<const DataTypeMap *>(expected_unwrapped.get());

            /// The value came from a `[...]` token: inferred as `Array` when the elements were
            /// homogeneous, as an unnamed `Tuple` otherwise.
            const bool inferred_from_array_token = inferred_array || (inferred_tuple && !inferred_tuple->hasExplicitNames());
            /// The value came from a `{...}` token: inferred as a named `Tuple`, as a `Map`, or as
            /// `Object` (its content is then unknown at the type level).
            const bool inferred_from_object_token
                = inferred_map || (inferred_tuple && inferred_tuple->hasExplicitNames()) || which_inferred.isObject();

            if (inferred_from_array_token)
            {
                if (expected_map && format_settings.json.read_map_as_array_of_tuples)
                {
                    /// A `Map` in this mode is an array of exactly two-element tuples. Do not
                    /// accept an arbitrary array merely because it has the right outer token:
                    /// `SerializationMap` delegates to the nested `Array(Tuple(key, value))`
                    /// serializer, which still validates both the tuple arity and its key/value
                    /// types.
                    /// Each pair is itself a `[...]` token: inferred as an unnamed `Tuple` when its
                    /// key and value differ in type, and as an `Array` when they are homogeneous
                    /// (`[[1,2],[3,4]]` is `Array(Array(Int64))`), which the tuple serializer still
                    /// reads positionally. Compare every pair against the unnamed
                    /// `Tuple(key, value)` the parser reads it into, so the arity and the
                    /// per-element checks of the array-token rule below apply to it.
                    auto pair_is_compatible = [&](const DataTypePtr & inferred_pair_type, const SampledValueEvidence & pair_evidence)
                    {
                        /// Pairs of different shapes (`[[1,1],["2","3"]]`) may make inference combine
                        /// them into `Array(Dynamic)`, losing the pair shape. The pairs may still
                        /// each parse into the destination, so the comparison is inconclusive, as
                        /// for any inferred `Dynamic` / `Variant`.
                        const WhichDataType which_inferred_pair(removeNullable(inferred_pair_type));
                        if (which_inferred_pair.isDynamic() || which_inferred_pair.isVariant())
                            return true;

                        const auto * inferred_pair_tuple = typeid_cast<const DataTypeTuple *>(inferred_pair_type.get());
                        if (!typeid_cast<const DataTypeArray *>(inferred_pair_type.get())
                            && !(inferred_pair_tuple && !inferred_pair_tuple->hasExplicitNames()))
                        {
                            /// An empty array is a valid empty `Map` in this mode. Schema inference
                            /// has no element to look at there: it types `[]` as `Array(Nothing)` and
                            /// then substitutes `String` for the incomplete element type, so an
                            /// inferred `String` element is a placeholder rather than a malformed pair
                            /// as long as every sampled array is empty (or the sample is unavailable,
                            /// in which case there is no evidence of a malformed pair at all).
                            if (isString(removeNullable(inferred_pair_type)))
                                return !evidence.column_index
                                    || sampled_values_are_arrays_of_size(*evidence.column_index, evidence.path, 0).value_or(true);
                            return false;
                        }

                        return types_are_compatible(
                            inferred_pair_type,
                            make_intrusive<DataTypeTuple>(DataTypes{expected_map->getKeyType(), expected_map->getValueType()}),
                            pair_evidence);
                    };

                    if (inferred_array)
                        return pair_is_compatible(
                            inferred_array->getNestedType(), nested_evidence(evidence, {SampledValueStep::Kind::ArrayElements}));

                    /// Pairs of different types (`[[1,1],["2","3"]]` with
                    /// `input_format_json_infer_array_of_dynamic_from_array_of_different_types` disabled)
                    /// make inference represent the outer array as an unnamed `Tuple` with one element
                    /// per pair. Every pair is still read into the `Tuple(key, value)` of the destination.
                    const auto & inferred_pairs = inferred_tuple->getElements();
                    for (size_t i = 0; i < inferred_pairs.size(); ++i)
                        if (!pair_is_compatible(inferred_pairs[i], nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                            return false;
                    return true;
                }

                if (expected_array)
                {
                    const auto & expected_element = expected_array->getNestedType();
                    if (inferred_array)
                        return types_are_compatible(
                            inferred_array->getNestedType(),
                            expected_element,
                            nested_evidence(evidence, {SampledValueStep::Kind::ArrayElements}));

                    const auto & inferred_elements = inferred_tuple->getElements();
                    for (size_t i = 0; i < inferred_elements.size(); ++i)
                        if (!types_are_compatible(
                                inferred_elements[i],
                                expected_element,
                                nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                            return false;
                    return true;
                }

                /// An unnamed `Tuple` destination reads the `[...]` token positionally. A named `Tuple`
                /// destination does so only when `input_format_json_read_named_tuples_as_objects` is
                /// disabled — with the default (enabled) it requires a `{...}` token, so the array
                /// token stays a mismatch for it.
                if (expected_tuple && (!expected_tuple->hasExplicitNames() || !format_settings.json.read_named_tuples_as_objects))
                {
                    const auto & expected_elements = expected_tuple->getElements();
                    if (inferred_array)
                    {
                        /// Schema inference loses the arity of a homogeneous JSON array by
                        /// representing it as `Array(...)`. The tuple parser does not: it requires
                        /// exactly one value per destination element. Recover the arity from the
                        /// parsed sample when possible; without it, stay conservative and avoid a
                        /// false-positive explanation for an unrelated parsing error.
                        if (!evidence.column_index)
                            return true;
                        if (const auto arrays_have_expected_size
                            = sampled_values_are_arrays_of_size(*evidence.column_index, evidence.path, expected_elements.size()))
                        {
                            if (!*arrays_have_expected_size)
                                return false;

                            /// The arity alone is not enough: each scalar inferred from the homogeneous
                            /// array must also be acceptable for its corresponding tuple element. For
                            /// example, `[1, 2]` does not fit `Tuple(Array(UInt8), Array(UInt8))`, and
                            /// `["oops", "text"]` does not fit `Tuple(UInt8, UInt8)`. The parser reads
                            /// the elements positionally, so the value-level evidence of each tuple
                            /// element covers only the array element at the same position: `[1, 2]`
                            /// fits `Tuple(Bool, UInt8)`, although `2` is not a `Bool` literal.
                            for (size_t i = 0; i < expected_elements.size(); ++i)
                                if (!types_are_compatible(
                                        inferred_array->getNestedType(),
                                        expected_elements[i],
                                        nested_evidence(evidence, {SampledValueStep::Kind::ArrayElement, i})))
                                    return false;
                            return true;
                        }
                        return true;
                    }

                    /// The parser requires exactly as many elements in the token as the destination
                    /// `Tuple` has, and an inferred unnamed `Tuple` preserves the element count.
                    const auto & inferred_elements = inferred_tuple->getElements();
                    if (inferred_elements.size() != expected_elements.size())
                        return false;
                    for (size_t i = 0; i < inferred_elements.size(); ++i)
                        if (!types_are_compatible(
                                inferred_elements[i],
                                expected_elements[i],
                                nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                            return false;
                    return true;
                }
            }

            if (inferred_from_object_token)
            {
                if (expected_map && format_settings.json.read_map_as_array_of_tuples)
                    return false;

                if (expected_tuple && expected_tuple->hasExplicitNames() && !format_settings.json.read_named_tuples_as_objects)
                    return false;

                /// The object keys are string tokens that the `Map` key type parses with its JSON text
                /// deserializer (`SerializationMap::deserializeTextJSONImpl` reads every key with the
                /// key serialization). When the object was inferred as a named `Tuple`, its element
                /// names are the actual keys of the data, so replay each of them through the key
                /// type's deserializer: a key the key type cannot parse (e.g. `"x"` for a
                /// `Map(UInt64, ...)` destination) is a genuine structure mismatch the parser rejects.
                /// For an inferred `Map` / `Object` the actual key strings are unknown at the type
                /// level, so — mirroring the inferred-`String`-into-scalar rule above — the key type is
                /// not checked there. With `input_format_json_read_map_as_array_of_tuples` enabled the
                /// parser reads a `Map` from a `[...]` token instead, so the keys are not replayed
                /// (conservatively compatible). The value types are compared in every case.
                if (expected_map)
                {
                    const auto & expected_value = expected_map->getValueType();
                    if (inferred_tuple)
                    {
                        if (!format_settings.json.read_map_as_array_of_tuples)
                        {
                            const auto & key_type = expected_map->getKeyType();
                            const auto key_serialization = key_type->getDefaultSerialization();
                            for (const auto & key : inferred_tuple->getElementNames())
                            {
                                WriteBufferFromOwnString key_token;
                                writeJSONString(key, key_token, format_settings);
                                ReadBufferFromString key_buffer(key_token.str());
                                auto key_column = key_type->createColumn();
                                if (!key_serialization->tryDeserializeTextJSON(*key_column, key_buffer, format_settings)
                                    || !key_buffer.eof())
                                    return false;
                            }
                        }
                        const auto & inferred_elements = inferred_tuple->getElements();
                        for (size_t i = 0; i < inferred_elements.size(); ++i)
                            if (!types_are_compatible(
                                    inferred_elements[i],
                                    expected_value,
                                    nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                                return false;
                        return true;
                    }
                    if (inferred_map)
                        return types_are_compatible(
                            inferred_map->getValueType(),
                            expected_value,
                            nested_evidence(evidence, {SampledValueStep::Kind::MapValues}));
                    /// Inferred `Object`: the value types are unknown at the type level.
                    return true;
                }

                if (expected_tuple && expected_tuple->hasExplicitNames() && format_settings.json.read_named_tuples_as_objects)
                {
                    /// Keys are matched to the element names; a key absent from the destination is
                    /// skipped when `input_format_json_ignore_unknown_keys_in_named_tuple` is enabled
                    /// (the default) and is a genuine error otherwise, so only then it stays a
                    /// mismatch. Elements of the destination missing from the data are filled with
                    /// defaults by default, so they are not required.
                    if (inferred_tuple)
                    {
                        const auto & expected_names = expected_tuple->getElementNames();
                        for (size_t i = 0; i < inferred_tuple->getElements().size(); ++i)
                        {
                            const auto it = std::ranges::find(expected_names, inferred_tuple->getElementNames()[i]);
                            if (it == expected_names.end())
                            {
                                if (format_settings.json.ignore_unknown_keys_in_named_tuple)
                                    continue;
                                return false;
                            }
                            if (!types_are_compatible(
                                    inferred_tuple->getElements()[i],
                                    expected_tuple->getElements()[it - expected_names.begin()],
                                    nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                                return false;
                        }
                        return true;
                    }
                    /// Inferred `Map` / `Object`: the keys are unknown at the type level, so whether
                    /// they match the element names cannot be decided — treat as compatible.
                    return true;
                }

                /// A `JSON` destination accepts an arbitrary object token.
                if (which_expected.isObject())
                    return true;
            }

            /// `SerializationJSON` accepts only an object token. Do this before the generic scalar
            /// compatibility rules below, which otherwise treat scalar JSON values as compatible with
            /// the `Object` type index. An inferred `String` that only stands in for missing evidence
            /// (see `sampled_values_are_inference_placeholders`) may be an empty object, which is valid.
            if (which_expected.isObject())
                return which_inferred.isString() && sampled_values_are_inference_placeholders(evidence);
        }

        /// Checked after the structured-token rule below, which mirrors the parser more closely for the
        /// nested destinations: an inferred structured type and a nested destination can share a least
        /// supertype (e.g. `Array(Int64)` and the `UInt8`-backed `Array(Bool)`) even when the parser
        /// rejects the actual nested values.
        if (tryGetLeastSupertype(DataTypes{inferred_type, expected_type}) != nullptr)
            return true;

        /// Formats that read values from text (e.g. every quoted string in `JSONEachRow`) keep fields as
        /// `String` during schema inference even when the real parser accepts them into richer scalar
        /// types — `UUID`, `IPv4` / `IPv6`, `Enum`, `FixedString`, `Decimal`, dates and times, etc. —
        /// because inference never reconstructs those from a string. The deserializers (`JSONExtractTree`
        /// and the `deserializeText*` family) parse such a string into essentially any scalar destination,
        /// so a `String` inferred there is not a reliable mismatch. Treat it as compatible for every
        /// scalar destination, so a genuine parse error elsewhere in the row does not pick up a misleading
        /// "structure mismatch" suffix. Two kinds of destination are kept as a mismatch: a numeric column
        /// when the inferred `String` is confirmed to hold genuinely non-numeric text (`inferred_is_text`;
        /// a quoted numeric string that the parser accepts into a numeric column is not confirmed as text
        /// and stays compatible) — the reliable "text where a number is expected" signal this diagnostic
        /// exists to surface — and a nested/complex column (`Array`, `Tuple`, `Map`), which genuinely
        /// cannot be built from a single scalar string (except in the whole-text formats, see below).
        /// Value inference of the text formats also promotes a string token to a date or a date with
        /// time (`input_format_try_infer_dates` / `input_format_try_infer_datetimes`), while the parser
        /// still hands the same string to the deserializer of the destination type. So, as for an
        /// inferred `String` below, such a value may be valid for a scalar destination that shares no
        /// supertype with the inferred type, e.g. `"2020-01-01"` for `Enum8('2020-01-01' = 1)` or for a
        /// `FixedString(10)` column. Keep a numeric, `Bool`, `UUID`, `IPv4`, `IPv6` or nested destination
        /// a mismatch: a date-shaped string is not a valid value there. The formats that store typed values keep the
        /// actual on-wire kind (e.g. a BSON datetime), so the inferred type is not widened from text there.
        if ((which_inferred.isDateOrDate32() || which_inferred.isDateTime() || which_inferred.isDateTime64())
            && !format_stores_typed_numeric_values && !expected_is_nested && !isBool(expected_unwrapped)
            && !which_expected.isObject() && !which_expected.isUUID() && !which_expected.isIPv4() && !which_expected.isIPv6()
            && !(which_expected.isInt() || which_expected.isUInt() || which_expected.isFloat() || which_expected.isDecimal()))
            return true;

        if (which_inferred.isString())
        {
            /// An inference placeholder is not a string token: `{}` is a valid empty `Map`, and `NULL`
            /// is read as the default of an `Array` or a `Bool` column with `input_format_null_as_default`.
            /// So when every sampled value is `NULL` or an empty object, the comparison is inconclusive.
            if (sampled_values_are_inference_placeholders(evidence))
                return true;

            /// `Bool` is backed by `UInt8` but is not a generic numeric destination: its deserializers
            /// accept only the bare literal tokens (`true` / `false` / `1` / `0`, ...), so a string
            /// value is a genuine structure mismatch even when it holds a quoted numeric (`"1"`) that a
            /// real numeric column would accept — the typed-token JSON formats reject any string token
            /// for a `Bool` column, and the `CSV` `Bool` deserializer reads the raw field without
            /// unquoting it. The exception are the formats that re-parse the content of every string
            /// value with the whole-text deserializer of the destination type (`JSONStringsEachRow`,
            /// ...): `SerializationBool::deserializeWholeText` accepts both the quoted numerics
            /// (`"1"` / `"0"`) and the word forms (`"true"` / `"false"`, ...), and the word forms stay
            /// `String` in the numbers-only second inference above, so the generic numeric rule below
            /// would wrongly flag a valid `"true"`. The content of the string is unknown at the type
            /// level, so for the whole-text formats a `String` into `Bool` is treated as compatible.
            if (isBool(expected_unwrapped))
            {
                if (format_reads_string_values_as_whole_text)
                    return true;
                /// The formats that cast a decoded source `String` column to the destination type read
                /// the value with the whole-text deserializer of `Bool`, which accepts both the word
                /// forms and the quoted numerics, so only a sampled value that is not a valid `Bool`
                /// text is a genuine mismatch there. The cast into a `Nullable(Bool)` destination goes
                /// through the `Nullable` serialization, which additionally accepts the `NULL` literal,
                /// so validate against the destination with its `Nullable` wrapper kept on.
                if (format_casts_string_source_columns && evidence.column_index)
                    return sampled_string_values_are_valid_text_for(
                               *evidence.column_index, evidence.path, removeLowCardinality(expected_type))
                        .value_or(true);
                /// The formats that read quoted text values (`MySQLDump`, the `Quoted` escaping rule) and
                /// `Values` read a `Bool` with `SerializationBool::deserializeTextQuoted`, which accepts a
                /// quoted literal (`'true'`, `'yes'`, `'1'`, ...) and parses its content like the whole-text
                /// deserializer. So only a sampled string that is not a valid `Bool` text is a mismatch,
                /// and when the values cannot be located in the sample the comparison is inconclusive.
                if (format_reads_quoted_text_values || format_reads_quoted_strings_into_nested_columns_as_whole_text)
                {
                    if (!evidence.column_index)
                        return true;
                    return sampled_string_values_are_valid_text_for(*evidence.column_index, evidence.path, expected_unwrapped)
                        .value_or(true);
                }
                if (format_casts_string_source_columns)
                    return true;
                /// The flat-text formats (`TSV`, `CSV`, ...) read a `Bool` with the text deserializers of
                /// `SerializationBool`, which accept the word forms (`yes`, `on`, `enabled`, ... under
                /// `allow_special_bool_values`, and the custom `bool_true_representation` /
                /// `bool_false_representation`) that schema inference keeps as `String`. So an inferred
                /// `String` alone is no evidence of a mismatch there: only a sampled value that is not a
                /// valid `Bool` text is one, and when the values cannot be located in the sample the
                /// comparison is inconclusive. The typed-token JSON formats reject any string token for a
                /// `Bool` column, and the formats that store typed values reject a string value, so they
                /// keep the stricter rule. A value that the numbers-from-strings inference pass types as a
                /// number is a quoted numeric (e.g. the `CSV` field `"1"`: an unquoted `1` would have been
                /// inferred as a number in the first place), which the flat-text `Bool` deserializers do
                /// not unquote, so it stays a mismatch as well.
                const bool confirmed_quoted_numeric = numbers_inference_available && evidence.numbers_inferred_type
                    && !type_is_confirmed_text(evidence.numbers_inferred_type);
                if (!format_reads_typed_json_value_tokens && !format_stores_typed_numeric_values && !confirmed_quoted_numeric)
                {
                    if (!evidence.column_index)
                        return true;
                    /// An empty sampled value is no evidence of a mismatch: the flat-text parsers fill an
                    /// empty field with the default (`input_format_csv_empty_as_default`, ...), while the
                    /// replay under the inferred `String` type cannot tell it from an empty string.
                    const auto serialization = expected_unwrapped->getDefaultSerialization();
                    return sampled_string_values_satisfy(
                               *evidence.column_index,
                               evidence.path,
                               [&](const String & text)
                               {
                                   if (text.empty())
                                       return true;
                                   auto is_valid_bool_text = [&](const String & value)
                                   {
                                       auto column = expected_unwrapped->createColumn();
                                       ReadBufferFromString buffer(value);
                                       return serialization->tryDeserializeWholeText(*column, buffer, format_settings);
                                   };
                                   if (is_valid_bool_text(text))
                                       return true;
                                   /// `CSV` skips leading spaces and tabs before a `Bool` field.
                                   const auto trimmed = trimSpacesAndTabsIfPadded(text);
                                   return trimmed && (trimmed->empty() || is_valid_bool_text(*trimmed));
                               })
                        .value_or(true);
                }
                return false;
            }

            /// The same exemption applies to the nested destinations: the whole-text formats re-parse the
            /// content of a string value with the whole-text deserializer of the destination type, and
            /// `Array` / `Tuple` / `Map` all implement it (through `SimpleTextSerialization`), so a string
            /// like `"[1,2]"` is a valid value for an `Array(UInt8)` column there and the content of the
            /// string is unknown at the type level. For the other formats a nested destination genuinely
            /// cannot be built from a single scalar string, so it stays a mismatch.
            if (expected_is_nested)
            {
                if (format_reads_string_values_as_whole_text)
                    return true;
                /// `Values` reads a quoted string literal for a top-level nested column with the
                /// whole-text deserializer of the column type (`ValuesBlockInputFormat::tryReadValue`),
                /// so `'[1,2]'` is a valid value for an `Array(UInt8)` column: only a sampled string
                /// that is not a valid text of the destination is a genuine mismatch there.
                if (format_reads_quoted_strings_into_nested_columns_as_whole_text && evidence.column_index
                    && evidence.path.empty())
                    return sampled_string_values_are_valid_text_for(
                               *evidence.column_index, evidence.path, removeLowCardinality(expected_type))
                        .value_or(true);
                /// The same reasoning as for `Bool` above: the cast-on-read formats build the nested
                /// value from the text of the source string, so a value like `[1,2]` is valid there.
                /// As for `Bool`, keep the `Nullable` wrapper (e.g. `Nullable(Tuple(...))`): the cast
                /// goes through the `Nullable` serialization, which also accepts the `NULL` literal.
                if (format_casts_string_source_columns && evidence.column_index)
                    return sampled_string_values_are_valid_text_for(
                               *evidence.column_index, evidence.path, removeLowCardinality(expected_type))
                        .value_or(true);
                if (format_casts_string_source_columns)
                    return true;
                /// As for `Bool` above, an empty field of a flat-text format is filled with the default
                /// of the nested destination (e.g. `[]` with `input_format_csv_empty_as_default`), and
                /// the replay under the inferred `String` type cannot tell it from an empty string. A
                /// non-empty field is not a mismatch either when it is a valid text of the destination:
                /// schema inference keeps an unquoted complex `CSV` field such as `[1]` (and any field
                /// with best-effort inference disabled) as `String`, while the flat-text deserializers of
                /// `Array` / `Map` / `Tuple` (`deserializeTextCSV`, `deserializeTextEscaped`, and
                /// `deserializeWholeText` for `XLSX` string cells) parse its content. So only a non-empty
                /// sampled value that is not a valid text of the destination is a genuine mismatch there.
                if (!format_reads_typed_json_value_tokens && !format_stores_typed_numeric_values && evidence.column_index)
                {
                    const auto nested_destination = removeLowCardinality(expected_type);
                    const auto nested_serialization = nested_destination->getDefaultSerialization();
                    const String lower_format_name = Poco::toLower(format_name);
                    const bool format_reads_escaped_fields
                        = ((lower_format_name.starts_with("tabseparated") || lower_format_name.starts_with("tsv"))
                           && !lower_format_name.starts_with("tabseparatedraw") && !lower_format_name.starts_with("tsvraw"))
                        || (lower_format_name.starts_with("customseparated")
                            && format_settings.custom.escaping_rule == FormatSettings::EscapingRule::Escaped)
                        || (lower_format_name == "regexp" && format_settings.regexp.escaping_rule == FormatSettings::EscapingRule::Escaped)
                        /// The escaping rules of `Template` are given per field in the template itself.
                        || lower_format_name.starts_with("template");
                    const WhichDataType which_nested(removeNullable(nested_destination));
                    const char nested_opening = which_nested.isArray() ? '[' : (which_nested.isMap() ? '{' : '(');
                    const char nested_closing = which_nested.isArray() ? ']' : (which_nested.isMap() ? '}' : ')');
                    return sampled_string_values_satisfy(
                               *evidence.column_index,
                               evidence.path,
                               [&](const String & text)
                               {
                                   if (text.empty())
                                       return true;
                                   auto is_valid_nested_text = [&](const String & value)
                                   {
                                       auto column = nested_destination->createColumn();
                                       ReadBufferFromString buffer(value);
                                       return nested_serialization->tryDeserializeWholeText(*column, buffer, format_settings);
                                   };
                                   if (is_valid_nested_text(text))
                                       return true;
                                   /// `CSV` skips leading spaces and tabs before a nested field.
                                   if (const auto trimmed = trimSpacesAndTabsIfPadded(text);
                                       trimmed && (trimmed->empty() || is_valid_nested_text(*trimmed)))
                                       return true;
                                   /// The formats with the `Escaped` rule sample a field through the
                                   /// `String` deserializer, which has already unescaped it, while
                                   /// `deserializeTextEscaped` of the nested destination parses the
                                   /// original escaped bytes: `['\\']` is a valid `Array(String)` field
                                   /// there, but its unescaped form `['\']` is not a valid whole text.
                                   /// The unescaping cannot be reverted exactly (both `\'` and `'` become
                                   /// `'`), so there a value that has the shape of the destination counts
                                   /// as valid.
                                   if (!format_reads_escaped_fields)
                                       return false;
                                   std::string_view shape = text;
                                   trimLeft(shape);
                                   trimRight(shape);
                                   return shape.size() >= 2 && shape.front() == nested_opening && shape.back() == nested_closing;
                               })
                        .value_or(true);
                }
                return false;
            }

            const bool expected_is_numeric = which_expected.isInt() || which_expected.isUInt() || which_expected.isFloat();
            if (!expected_is_numeric)
                return true;

            /// The binary formats that store typed values (`BSONEachRow`, `MsgPack`) read a wide integer
            /// (`Int128`, `UInt128`, `Int256`, `UInt256`, `Int512`, `UInt512`) from binary data of exactly its
            /// size, which their schema readers report as `String`. Such a value is a genuine mismatch only
            /// when its size differs (a string of the same size is not told apart from binary data here,
            /// staying on the low-false-positive side).
            if (format_stores_typed_numeric_values
                && (which_expected.isInt128() || which_expected.isUInt128() || which_expected.isInt256()
                    || which_expected.isUInt256() || which_expected.isInt512() || which_expected.isUInt512()))
            {
                if (!evidence.column_index)
                    return true;
                const size_t value_size = expected_unwrapped->getSizeOfValueInMemory();
                return sampled_string_values_satisfy(
                           *evidence.column_index, evidence.path, [&](const String & value) { return value.size() == value_size; })
                    .value_or(true);
            }

            /// The formats that cast a decoded source `String` column to the destination type (the
            /// columnar formats and `Native`) accept a numeric string such as `"1"` into a numeric
            /// column, exactly like the text formats do — but the second inference pass cannot tell
            /// that string apart from genuine text, because it re-reads the same typed `String` column
            /// whatever the numbers-from-strings settings say. Inspect the sampled values instead,
            /// validating them with the destination's own whole-text parse — the same contract the
            /// cast applies — so a value like `-1` or `1.5` counts as numeric text for a `Float64`
            /// column but stays a genuine mismatch for a `UInt8` one. A `Nullable` numeric destination
            /// accepts any string value: `castColumn` of a `String` source column into a `Nullable`
            /// type deliberately turns unparsable text into `NULL` instead of throwing.
            if (format_casts_string_source_columns)
            {
                if (removeLowCardinality(expected_type)->isNullable())
                    return true;
                if (!evidence.column_index)
                    return true;
                return sampled_string_values_are_valid_text_for(*evidence.column_index, evidence.path, expected_unwrapped)
                    .value_or(true);
            }

            if (!type_is_confirmed_text(evidence.numbers_inferred_type))
                return true;

            /// A `String` in both inference passes still does not prove non-numeric content: the
            /// inference policies keep some numbers as `String` on purpose — a number with a leading zero
            /// (`01`), every value of `TSV` / `CSV` with `input_format_*_use_best_effort_in_schema_inference`
            /// disabled, and every value of the whole-text formats such as `Form` — while the parser reads
            /// them into a numeric column just fine. So before reporting a value as genuine text, validate
            /// the sampled values with the whole-text deserializer of the destination type (`01` and `1`
            /// are valid for a `UInt8` column), keeping the `Nullable` wrapper, as its whole-text
            /// deserializer also accepts the `NULL` literal. The whole-text formats re-parse the string
            /// with exactly that deserializer, so a value it rejects (`1.5` for `UInt8`) is a mismatch
            /// there. The other formats read the field as a number, and a number that does not fit the
            /// destination (`1.5` for `UInt8`) is a value-level error, as when inference types it as
            /// `Float64` — so there only a value that is not a number at all (`x`) is a mismatch.
            if (evidence.column_index)
            {
                const auto destination = removeLowCardinality(expected_type);
                const auto destination_serialization = destination->getDefaultSerialization();
                const auto number_type = make_intrusive<DataTypeFloat64>();
                const auto number_serialization = number_type->getDefaultSerialization();
                auto is_valid_text = [&](const DataTypePtr & type, const SerializationPtr & serialization, const String & text)
                {
                    auto column = type->createColumn();
                    ReadBufferFromString buffer(text);
                    return serialization->tryDeserializeWholeText(*column, buffer, format_settings);
                };
                return sampled_string_values_satisfy(
                           *evidence.column_index,
                           evidence.path,
                           [&](const String & text)
                           {
                               /// An empty sampled value is no evidence of text: the parsers of the
                               /// text formats fill an empty field with the default value (e.g.
                               /// `input_format_csv_empty_as_default`), while the replay under the
                               /// inferred `Nullable(String)` or `String` type cannot tell such a field
                               /// from an empty string (`input_format_csv_missing_nullable_as_empty_string`,
                               /// `schema_inference_make_columns_nullable` = 0). Stay inconclusive.
                               if (text.empty())
                                   return true;
                               if (is_valid_text(destination, destination_serialization, text))
                                   return true;
                               if (format_reads_string_values_as_whole_text)
                                   return false;
                               /// The typed-token JSON parsers accept a quoted boolean word (`"true"`,
                               /// `"false"`) into a numeric column: `SerializationNumber<T>::deserializeTextJSON`
                               /// skips the opening quote before trying the word, always for the `UInt8` /
                               /// `Int8` columns and under `input_format_json_read_bools_as_numbers` for
                               /// the others. Both inference passes keep such a value as `String`.
                               if (format_reads_typed_json_value_tokens && (text == "true" || text == "false")
                                   && (which_expected.isUInt8() || which_expected.isInt8() || format_settings.json.read_bools_as_numbers))
                                   return true;
                               if (is_valid_text(number_type, number_serialization, text))
                                   return true;
                               /// The parsers of these formats may skip whitespace around a numeric
                               /// field (`CSV` skips leading spaces and tabs before a number even with
                               /// `input_format_csv_trim_whitespaces` disabled), while the replay under
                               /// the inferred `String` type keeps it. So validate the trimmed value too.
                               const auto trimmed = trimSpacesAndTabsIfPadded(text);
                               if (!trimmed)
                                   return false;
                               return trimmed->empty() || is_valid_text(destination, destination_serialization, *trimmed)
                                   || is_valid_text(number_type, number_serialization, *trimmed);
                           })
                    .value_or(false);
            }

            return false;
        }

        /// A numeric value that schema inference widened to `Int64` / `UInt64` / `Float64` is accepted by
        /// the text / JSON deserializers into many scalar destinations that share no common supertype with
        /// the widened numeric type: an integer into `DateTime` / `Date` (read as a Unix timestamp), into an
        /// `Enum` (by its numeric value), into `Decimal`, and so on. So an inferred numeric type is not a
        /// reliable structure mismatch for a scalar destination (the string-only `UUID` / `IPv4` / `IPv6`
        /// destinations were already handled above). Only a nested destination (`Array`, `Tuple`, `Map`),
        /// which cannot be built from a single scalar, stays a mismatch.
        if (inferred_is_numeric)
            return !expected_is_nested;

        /// The formats that cast a decoded source column to the destination type (`Native`, `Parquet`,
        /// `Arrow`, `ORC`, ...) convert between scalar types with `castColumn`, which succeeds or fails
        /// depending on the values rather than on the types: `Date32` -> `UInt8`, `Decimal` -> `Float64`
        /// and `FixedString(1)` -> `UInt8` are all valid. So a scalar source into a scalar destination is
        /// not a structure mismatch there (the scalar destinations that never accept a number — `UUID`,
        /// `IPv6` — were already handled above). Only a nested source or destination stays a mismatch.
        const bool inferred_is_nested = which_inferred.isArray() || which_inferred.isTuple() || which_inferred.isMap()
            || which_inferred.isObject();
        if (format_casts_string_source_columns && !inferred_is_nested && !expected_is_nested && !which_expected.isObject())
            return true;

        /// A nested source and a nested destination of the same kind are read (or cast with `castColumn`)
        /// element by element, so they may share no least supertype even though every element is valid:
        /// e.g. an inferred `Array(Nullable(String))` holding a `UUID` text for an `Array(UUID)` column, or
        /// a decoded `Array(Date32)` for an `Array(UInt8)` column. Compare their elements with the same
        /// rules instead of reporting the whole column as a mismatch. The typed-token JSON formats have
        /// their own token-shape rules for the nested destinations above.
        if (format_reads_typed_json_value_tokens)
            return false;

        if (const auto * inferred_array = typeid_cast<const DataTypeArray *>(inferred_unwrapped.get()))
        {
            if (const auto * expected_array = typeid_cast<const DataTypeArray *>(expected_unwrapped.get()))
                return types_are_compatible(
                    inferred_array->getNestedType(),
                    expected_array->getNestedType(),
                    nested_evidence(evidence, {SampledValueStep::Kind::ArrayElements}));
        }

        if (const auto * inferred_tuple = typeid_cast<const DataTypeTuple *>(inferred_unwrapped.get()))
        {
            const auto * expected_tuple = typeid_cast<const DataTypeTuple *>(expected_unwrapped.get());

            /// The schema readers of the binary formats that store typed values (`BSONEachRow`,
            /// `MsgPack`) represent a heterogeneous stored document or array as a `Tuple`, while their
            /// parsers read the members of a stored document into a `Map` (and a named `Tuple` by the
            /// member names), and the elements of a stored array into an `Array`. Follow the same
            /// mapping: compare every element against the destination's element type, and the elements
            /// of a `Tuple` by name (the implicit names `1`, `2`, ... of an unnamed one included); a
            /// destination element without a same-named source element leaves the comparison
            /// inconclusive.
            if (format_stores_typed_numeric_values)
            {
                DataTypePtr expected_element_type;
                if (const auto * expected_array = typeid_cast<const DataTypeArray *>(expected_unwrapped.get()))
                    expected_element_type = expected_array->getNestedType();
                else if (const auto * expected_map = typeid_cast<const DataTypeMap *>(expected_unwrapped.get()))
                    expected_element_type = expected_map->getValueType();

                if (expected_element_type)
                {
                    const auto & inferred_elements = inferred_tuple->getElements();
                    for (size_t i = 0; i < inferred_elements.size(); ++i)
                        if (!types_are_compatible(
                                inferred_elements[i],
                                expected_element_type,
                                nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                            return false;
                    return true;
                }

                /// A stored document (an inferred `Tuple` with explicit names) is read into a `Tuple` by
                /// its member names, including an unnamed `Tuple`, whose elements have the implicit names
                /// `1`, `2`, ... (`BSONEachRowRowInputFormat::readTuple` uses `tryGetPositionByName`).
                if (expected_tuple && inferred_tuple->hasExplicitNames())
                {
                    const auto & expected_elements = expected_tuple->getElements();
                    const auto & expected_element_names = expected_tuple->getElementNames();
                    for (size_t i = 0; i < expected_elements.size(); ++i)
                    {
                        auto inferred_position = inferred_tuple->tryGetPositionByName(expected_element_names[i]);
                        if (!inferred_position)
                            return true;
                        if (!types_are_compatible(
                                inferred_tuple->getElement(*inferred_position),
                                expected_elements[i],
                                nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, *inferred_position})))
                            return false;
                    }
                    return true;
                }
            }

            /// The cast of a named `Tuple` maps the elements by name (`FunctionCast::createTupleWrapper`,
            /// and the struct conversion of the `Arrow`-based readers), so it may project away or reorder
            /// the source elements. Follow the same mapping; a destination element without a same-named
            /// source element leaves the comparison inconclusive.
            if (format_casts_string_source_columns && expected_tuple && inferred_tuple->hasExplicitNames()
                && expected_tuple->hasExplicitNames())
            {
                const auto & expected_elements = expected_tuple->getElements();
                const auto & expected_element_names = expected_tuple->getElementNames();
                for (size_t i = 0; i < expected_elements.size(); ++i)
                {
                    auto inferred_position = inferred_tuple->tryGetPositionByName(expected_element_names[i]);
                    if (!inferred_position)
                        return true;
                    if (!types_are_compatible(
                            inferred_tuple->getElement(*inferred_position),
                            expected_elements[i],
                            nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, *inferred_position})))
                        return false;
                }
                return true;
            }

            if (expected_tuple && inferred_tuple->getElements().size() == expected_tuple->getElements().size())
            {
                const auto & inferred_elements = inferred_tuple->getElements();
                const auto & expected_elements = expected_tuple->getElements();
                for (size_t i = 0; i < inferred_elements.size(); ++i)
                    if (!types_are_compatible(
                            inferred_elements[i],
                            expected_elements[i],
                            nested_evidence(evidence, {SampledValueStep::Kind::TupleElement, i})))
                        return false;
                return true;
            }
        }

        if (const auto * inferred_map = typeid_cast<const DataTypeMap *>(inferred_unwrapped.get()))
        {
            if (const auto * expected_map = typeid_cast<const DataTypeMap *>(expected_unwrapped.get()))
                /// The sampled keys cannot be located, so they are compared without value-level evidence.
                return types_are_compatible(inferred_map->getKeyType(), expected_map->getKeyType(), SampledValueEvidence{})
                    && types_are_compatible(
                           inferred_map->getValueType(),
                           expected_map->getValueType(),
                           nested_evidence(evidence, {SampledValueStep::Kind::MapValues}));
        }

        /// `castColumn` also converts between an `Array` of key / value pairs and a `Map`, in both
        /// directions (`FunctionCast::createArrayToMapWrapper`, `createMapToArrayWrapper`), so the cast-on-
        /// read formats accept e.g. a decoded `Array(Tuple(String, UInt8))` into a `Map(String, UInt8)`
        /// column (with `input_format_native_allow_types_conversion`). Compare the keys and the values.
        if (format_casts_string_source_columns)
        {
            const auto * inferred_array = typeid_cast<const DataTypeArray *>(inferred_unwrapped.get());
            const auto * expected_map = typeid_cast<const DataTypeMap *>(expected_unwrapped.get());
            const auto * inferred_map = typeid_cast<const DataTypeMap *>(inferred_unwrapped.get());
            const auto * expected_array = typeid_cast<const DataTypeArray *>(expected_unwrapped.get());
            if (inferred_array && expected_map)
            {
                /// An empty array (`Array(Nothing)`) is cast to an empty `Map` (`FunctionCast::createMapWrapper`).
                if (WhichDataType(removeNullable(inferred_array->getNestedType())).isNothing())
                    return true;
                if (const auto * pair = typeid_cast<const DataTypeTuple *>(removeNullable(inferred_array->getNestedType()).get());
                    pair && pair->getElements().size() == 2)
                {
                    const auto elements = nested_evidence(evidence, {SampledValueStep::Kind::ArrayElements});
                    return types_are_compatible(
                               pair->getElement(0),
                               expected_map->getKeyType(),
                               nested_evidence(elements, {SampledValueStep::Kind::TupleElement, 0}))
                        && types_are_compatible(
                               pair->getElement(1),
                               expected_map->getValueType(),
                               nested_evidence(elements, {SampledValueStep::Kind::TupleElement, 1}));
                }
            }
            else if (const auto * inferred_tuple = typeid_cast<const DataTypeTuple *>(inferred_unwrapped.get());
                     inferred_tuple && expected_map && inferred_tuple->getElements().size() == 2)
            {
                /// A `Tuple` of an array of keys and an array of values is also cast to a `Map`
                /// (`FunctionCast::createMapWrapper`). The sampled values cannot be located element by
                /// element here, so they are compared without value-level evidence.
                const auto * keys = typeid_cast<const DataTypeArray *>(removeNullable(inferred_tuple->getElement(0)).get());
                const auto * values = typeid_cast<const DataTypeArray *>(removeNullable(inferred_tuple->getElement(1)).get());
                if (keys && values)
                    return types_are_compatible(keys->getNestedType(), expected_map->getKeyType(), SampledValueEvidence{})
                        && types_are_compatible(values->getNestedType(), expected_map->getValueType(), SampledValueEvidence{});
            }
            else if (inferred_map && expected_array)
            {
                if (const auto * pair = typeid_cast<const DataTypeTuple *>(removeNullable(expected_array->getNestedType()).get());
                    pair && pair->getElements().size() == 2)
                    /// The sampled keys cannot be located, so they are compared without value-level evidence.
                    return types_are_compatible(inferred_map->getKeyType(), pair->getElement(0), SampledValueEvidence{})
                        && types_are_compatible(
                               inferred_map->getValueType(),
                               pair->getElement(1),
                               nested_evidence(evidence, {SampledValueStep::Kind::MapValues}));
            }
        }

        /// The binary formats that store typed values read a `Tuple` destination from both a stored
        /// array and a stored document (`BSONEachRowRowInputFormat::readTuple`), while their schema
        /// readers canonicalize a homogeneous array to `Array` and a homogeneous document to `Map`.
        /// The arity and the keys of such a value are unknown at the type level, so only compare its
        /// element type against every element of the destination `Tuple`, without value-level evidence.
        if (format_stores_typed_numeric_values)
        {
            if (const auto * expected_tuple = typeid_cast<const DataTypeTuple *>(expected_unwrapped.get()))
            {
                DataTypePtr inferred_element_type;
                if (const auto * inferred_array = typeid_cast<const DataTypeArray *>(inferred_unwrapped.get()))
                    inferred_element_type = inferred_array->getNestedType();
                else if (const auto * inferred_map = typeid_cast<const DataTypeMap *>(inferred_unwrapped.get()))
                    inferred_element_type = inferred_map->getValueType();

                if (inferred_element_type)
                    return std::all_of(
                        expected_tuple->getElements().begin(),
                        expected_tuple->getElements().end(),
                        [&](const DataTypePtr & expected_element)
                        { return types_are_compatible(inferred_element_type, expected_element, SampledValueEvidence{}); });
            }
        }

        return false;
    };

    /// Formats without a strict column order (`JSONEachRow`, `TSKV`) yield named columns whose order
    /// may differ from the destination, so match them against the expected columns by name. Strict-
    /// order formats (`TSV`, `CSV`, `Values`) yield positional placeholder names like `c1`, `c2`, ...
    /// that do not line up with the destination column names, so compare those positionally.

    /// Whether the format identifies fields by name is decided by the format's schema reader, mirroring
    /// the real parser. Two cases map fields to columns by name: formats whose schema reader does not
    /// impose a strict column order (`JSONEachRow`, `TSKV`, `BSONEachRow`, ...), and formats whose
    /// schema reader reports that the parser maps columns by name (the `*WithNames*` family when
    /// `input_format_with_names_use_header` is enabled, and the formats that store named columns:
    /// `Native`, `Avro`, `Parquet` / `Arrow` / `ORC`, the named columnar JSON formats, ...). Everything
    /// else is compared by position — in particular a `*WithNames*` format read with the header
    /// disabled, where the parser ignores the file's names and maps columns positionally even though
    /// schema inference still reports those names, and `Npy`, whose parser writes its single column
    /// positionally even though its schema reader always names that column `array` (which is why
    /// `FormatFactory::checkIfFormatSupportsSubsetOfColumns` must not be used as the signal here).
    /// A destination with duplicate column names cannot be matched by name unambiguously (a degenerate
    /// case that does not occur for a real table); compare it positionally, as before.
    UnorderedSetWithMemoryTracking<std::string_view> expected_names;
    for (const auto & column : expected)
        expected_names.insert(column.name);

    const bool match_by_name = expected_names.size() == expected.size()
        && (format_maps_columns_by_name || !format_has_strict_order_of_columns);

    /// With `input_format_import_nested_json` enabled, the `JSONEachRowRowInputFormat` family maps a
    /// top-level object field (`{"n": {...}}`) onto the dotted columns of a `Nested` carrier (`n.i`,
    /// ...). Schema inference cannot represent that mapping — it reports the top-level field as a
    /// single `Tuple` column — so the name-based comparison below would either treat the carrier field
    /// as unknown (hiding a real mismatch inside the nested data) or report a mismatch for perfectly
    /// valid nested input. Skip the diagnostic when that mode can actually apply: the setting is
    /// enabled, the format identifies fields by name and its parser registers `Nested` prefixes, and
    /// the destination has a dotted column for the parser to register as such a prefix. Other by-name
    /// parsers (`Form`, `TSKV`, ...) ignore the setting and look the field names up exactly, so the
    /// comparison stays valid for them.
    if (format_settings.import_nested_json && match_by_name && format_imports_nested_json_objects
        && std::any_of(
            expected.begin(), expected.end(), [](const auto & column) { return column.name.find('.') != String::npos; }))
        return {};

    bool corresponds = true;
    if (match_by_name)
    {
        /// Resolve names the same way the real parser does. The parsers that resolve field names through
        /// `CaseAwareBlockNameMap` honor `input_format_column_name_matching_mode` (`auto` by default: an
        /// exact-case match first, then a case-insensitive one) — a plain exact lookup would miss, for
        /// example, a `JSONEachRow` field `A` destined for a column `a`, dropping the diagnostic for a
        /// mismatch the parser does detect. But not every by-name parser does that: `TSKV` and `Form`
        /// look names up in a plain hash map and `Native` / `Avro` use `Block::getByName`, all exact
        /// regardless of the setting — there a case-only difference (`A=...` into a column `a`) is a
        /// genuine unknown field the parser rejects (`input_format_skip_unknown_fields` permitting), so
        /// treating it as a match would suppress the explanation. Use the parser's own resolution mode,
        /// reported by the schema reader.
        VectorWithMemoryTracking<DataTypePtr> expected_types;
        expected_types.reserve(expected.size());
        /// The declared names of a metadata section are validated by an exact lookup, whatever the
        /// resolution mode of the data fields (see `validatesSchemaAsMetadataByExactName`).
        const auto matching_case_sensitivity = format_validates_schema_as_metadata_by_exact_name
            ? FormatSettings::InputFormatColumnMatchingCaseSensitivity::MATCH_CASE
            : format_uses_case_insensitive_column_matching
            ? FormatSettings::InputFormatColumnMatchingCaseSensitivity::IGNORE_CASE
            : format_honors_column_name_matching_mode
                ? format_settings.input_format_column_matching_case_sensitivity
                : FormatSettings::InputFormatColumnMatchingCaseSensitivity::MATCH_CASE;
        CaseAwareBlockNameMap expected_by_name(matching_case_sensitivity);
        expected_by_name.setSize(expected.size());
        for (const auto & column : expected)
        {
            expected_by_name.add(column.name, expected_types.size());
            expected_types.push_back(column.type);
        }

        /// Named formats may legitimately omit columns — they are filled with defaults — and reorder
        /// them, so do not require the counts to be equal: only the columns actually present in the input
        /// have to be type-compatible with their destination. A column missing from the input is not a
        /// structure mismatch, unless the parser rejects missing columns (`Parquet` / `Arrow` / `ORC`
        /// with `input_format_*_allow_missing_columns` disabled).
        VectorWithMemoryTracking<bool> expected_present(expected.size(), false);
        size_t inferred_index = 0;
        for (const auto & column : inferred)
        {
            const size_t current_index = inferred_index;
            ++inferred_index;

            size_t position = CaseAwareBlockNameMap::NOT_FOUND;
            try
            {
                position = expected_by_name.get(column.name);
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// A field name that resolves ambiguously under case-insensitive matching (the destination
                /// has columns differing only in case) cannot be attributed to a single column. This is a
                /// rare, pathological destination; stay on the low-false-positive side and do not treat it
                /// as a structure mismatch, so it is Ok to ignore the exception here.
                continue;
            }

            if (position == CaseAwareBlockNameMap::NOT_FOUND)
            {
                /// A field present in the input but unknown to the destination. When
                /// `input_format_skip_unknown_fields` is enabled (the default), the parser legally
                /// skips such fields, so this is not a structure mismatch. The same holds regardless
                /// of the setting for formats whose parser drops unknown fields unconditionally
                /// (`Avro`, the columnar `Parquet` / `Arrow` / `ORC`). Otherwise the parser rejects
                /// the row precisely because of the unknown field (`INCORRECT_DATA`), and pointing
                /// out the differing structure is accurate.
                /// A declared name of a validated metadata section that is unknown to the destination is
                /// skipped by `JSONUtils::validateMetadataByHeader`, and the data field it describes may
                /// still be matched to a column case-insensitively: it constrains nothing.
                if (format_settings.skip_unknown_fields || format_always_skips_unknown_fields
                    || format_validates_schema_as_metadata_by_exact_name)
                    continue;
                corresponds = false;
                break;
            }
            if (!types_are_compatible(column.type, expected_types[position], top_level_evidence(current_index)))
            {
                corresponds = false;
                break;
            }
            expected_present[position] = true;
        }

        if (corresponds && !format_allows_missing_named_columns)
        {
            /// The columnar readers also resolve a requested column such as `a.x` by extracting it from a
            /// source column `a` (`NestedColumnExtractHelper`), which the inferred schema does not show as
            /// a separate column. Treat a destination column that may be such a subcolumn of an inferred
            /// column as present, rather than reporting it as missing.
            CaseAwareBlockNameMap inferred_by_name(matching_case_sensitivity);
            inferred_by_name.setSize(inferred.size());
            size_t inferred_position = 0;
            for (const auto & column : inferred)
            {
                /// The map reserves the empty name as its empty key.
                if (!column.name.empty())
                    inferred_by_name.add(column.name, inferred_position);
                ++inferred_position;
            }

            auto may_be_subcolumn_of_inferred = [&](const String & name)
            {
                for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
                {
                    if (dot == 0)
                        continue;
                    try
                    {
                        if (inferred_by_name.get(name.substr(0, dot)) != CaseAwareBlockNameMap::NOT_FOUND)
                            return true;
                    }
                    catch (...) // NOLINT(bugprone-empty-catch)
                    {
                        /// An ambiguous case-insensitive match: stay on the low-false-positive side, so it
                        /// is Ok to ignore the exception here.
                        return true;
                    }
                }
                return false;
            };

            size_t expected_position = 0;
            for (const auto & column : expected)
            {
                const bool present = expected_present[expected_position];
                ++expected_position;
                if (!present && !may_be_subcolumn_of_inferred(column.name))
                {
                    corresponds = false;
                    break;
                }
            }
        }
    }
    else
    {
        /// Positional formats: each position must be compatible. Formats that legally accept a variable
        /// Formats that legally accept a variable number of columns may omit trailing columns, which
        /// are filled with defaults. Most also accept extra columns. `JSONCompactColumns` accepts the
        /// former but rejects the latter, so keep the two directions distinct.
        if ((inferred.size() < expected.size() && !format_allows_fewer_columns_than_expected)
            || (inferred.size() > expected.size() && !format_allows_variable_number_of_columns))
            corresponds = false;
        size_t inferred_index = 0;
        for (auto it_inferred = inferred.begin(), it_expected = expected.begin();
             corresponds && it_inferred != inferred.end() && it_expected != expected.end();
             ++it_inferred, ++it_expected, ++inferred_index)
        {
            if (!types_are_compatible(it_inferred->type, it_expected->type, top_level_evidence(inferred_index)))
                corresponds = false;
        }
    }

    if (corresponds)
        return {};

    auto format_structure = [](const NamesAndTypesList & columns)
    {
        WriteBufferFromOwnString out;
        for (const auto & column : columns)
            out << "    " << backQuoteIfNeed(column.name) << ' ' << column.type->getName() << '\n';
        return out.str();
    };

    return fmt::format(
        "\nThe structure of the data being inserted does not match the structure expected by the query, "
        "which is likely the cause of the parsing error.\n"
        "Inferred structure of the input data (in format `{}`):\n{}"
        "Expected structure:\n{}",
        format_name, format_structure(inferred), format_structure(expected));
}

}

String getInsertDataSchemaMismatchDescription(
    std::string_view data,
    const String & format_name,
    const Block & expected_header,
    const ContextPtr & context,
    std::optional<size_t> rows_reached_by_parser,
    bool data_is_truncated)
{
    if (data.empty())
        return {};

    /// The diagnostic decodes the sample again (the probe and inference reads of the schema reader and
    /// the replay of the sample), and some readers decode more of it than the failed insert did. For
    /// example, `NativeSchemaReader` decodes every column of the first block, so a column the insert
    /// never reached may declare a huge string size in a few bytes of input, and the column is resized
    /// to the declared size before the missing payload is detected. The checks on the captured bytes do
    /// not bound such allocations, so run the whole diagnostic under a memory tracker with a hard limit
    /// proportional to the sample: the tracker rejects an allocation over the limit before it is made,
    /// and the explanation is then omitted.
    /// The tracker is declared before the switcher, so it outlives the switch to it.
    std::unique_ptr<MemoryTracker> diagnostic_memory_tracker;
    try
    {
        /// Setting up the tracker allocates as well, so it is inside the `try` too.
        diagnostic_memory_tracker = tryCreateMemoryTrackerUnderCurrentQuery(VariableContext::Process);
        if (diagnostic_memory_tracker)
        {
            diagnostic_memory_tracker->setDriftExpected();
            diagnostic_memory_tracker->setHardLimit(static_cast<Int64>(std::max<size_t>(data.size() * 16, 64_MiB)));
            diagnostic_memory_tracker->setDescription("(for insert schema mismatch diagnostic)");
        }

        std::optional<MemoryTrackerSwitcher> switcher;
        if (diagnostic_memory_tracker)
            switcher.emplace(diagnostic_memory_tracker.get());

        return getInsertDataSchemaMismatchDescriptionImpl(data, format_name, expected_header, context, rows_reached_by_parser, data_is_truncated);
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// This is a best-effort diagnostic attached to another exception: an error here, such as
        /// exceeding the memory limit above, must not replace the original error, so it is Ok to ignore it.
        return {};
    }
}

namespace
{

/// Calls `callback` with the decimal number that follows every occurrence of `prefix` in `message`.
/// When `terminator` is not empty, the number is required to be followed by it. Occurrences that are
/// not followed by a well-formed number are skipped.
template <typename Callback>
void forEachRowNumberAfter(std::string_view message, std::string_view prefix, std::string_view terminator, Callback && callback)
{
    for (size_t marker_pos = message.find(prefix); marker_pos != std::string_view::npos; marker_pos = message.find(prefix, marker_pos + 1))
    {
        size_t pos = marker_pos + prefix.size();
        size_t rows = 0;
        size_t digits = 0;
        bool overflow = false;
        for (; pos < message.size() && isNumericASCII(message[pos]); ++pos, ++digits)
        {
            if (digits > 18) /// Do not overflow on a bogus message.
            {
                overflow = true;
                break;
            }
            rows = rows * 10 + (message[pos] - '0');
        }

        if (!overflow && digits != 0 && (terminator.empty() || message.substr(pos).starts_with(terminator)))
            callback(rows);
    }
}

}

std::optional<size_t> getRowsReachedFromParseErrorMessage(std::string_view message)
{
    /// The message contains untrusted text next to the row marker appended by the parser: the excerpt of
    /// the data quoted in the parser's message, the verbose diagnostic that `IRowInputFormat` appends after
    /// the marker (it prints the fields of the failing row that were parsed successfully), and the
    /// user-chosen file name in the "(in file/uri <path>)" suffix. Any of them may contain a lookalike of
    /// a row marker, and a lookalike cannot be told apart from the genuine marker by its position. So take
    /// the smallest row bound over all occurrences of all marker forms. The genuine marker is among them,
    /// so the result can never exceed the true bound: a smaller bound only shrinks the sample (an
    /// explanation is lost at worst), while a larger one would sample rows the parser never reached and
    /// could turn a value-level error into a bogus structure mismatch.
    std::optional<size_t> rows_reached;
    auto consider = [&](size_t bound)
    {
        if (!rows_reached || bound < *rows_reached)
            rows_reached = bound;
    };

    /// `IRowInputFormat` appends "(at row N)" where the counter already includes the failing row.
    forEachRowNumberAfter(message, "(at row ", ")", [&](size_t rows) { consider(std::max<size_t>(rows, 1)); }); /// Be defensive about a zero.

    /// `ValuesBlockInputFormat` appends " at row N" where the counter is the number of rows that were
    /// parsed completely, so the parser has reached one row more than that.
    forEachRowNumberAfter(message, " at row ", "", [&](size_t rows) { consider(rows + 1); });

    /// `ValuesBlockInputFormat` also appends " in one of the first N rows" when the batched evaluation
    /// of templated expressions fails: the failing row is unknown there, but all N rows were read.
    forEachRowNumberAfter(message, " in one of the first ", " rows", [&](size_t rows) { consider(rows); });

    /// `ExcelInputFormat` (`XLSX` / `XLS`) appends "of row N of the range", where N is the 1-based number
    /// of the failing data row (the header excluded, as in `ExcelSchemaReader`).
    forEachRowNumberAfter(message, "of row ", " of the range", [&](size_t rows) { consider(std::max<size_t>(rows, 1)); });

    return rows_reached;
}

String getInsertDataSchemaMismatchDescriptionFromFile(
    const String & file_path,
    const String & compression_method,
    const String & format_name,
    const Block & expected_header,
    const ContextPtr & context,
    std::optional<size_t> rows_reached_by_parser)
{
    String prefix;
    bool prefix_is_truncated = false;
    try
    {
        if (format_name.empty() || !FormatFactory::instance().checkIfFormatHasSchemaReader(format_name))
            return {};

        /// Only a regular file can be read a second time. A named pipe or a character device (e.g.
        /// `/dev/stdin`) was consumed by the failed attempt, and opening a FIFO again blocks until
        /// another writer appears, so the original exception would never be reported.
        std::error_code ec;
        if (!std::filesystem::is_regular_file(file_path, ec))
            return {};

        /// Decompress the same way the INSERT itself does (see getReadBufferFromASTInsertQuery), so the
        /// prefix given to schema inference is the actual data.
        auto buffer = wrapReadBufferWithCompressionMethod(
            std::make_unique<ReadBufferFromFile>(file_path),
            chooseCompressionMethod(file_path, compression_method),
            /*zstd_window_log_max=*/ 0,
            context->getSettingsRef()[Setting::snappy_mode]);

        /// Cap the prefix by the same bound schema inference itself uses for sampling.
        size_t max_bytes = context->getSettingsRef()[Setting::input_format_max_bytes_to_read_for_schema_inference];
        while (prefix.size() < max_bytes && !buffer->eof())
        {
            size_t to_copy = std::min(max_bytes - prefix.size(), buffer->available());
            prefix.append(buffer->position(), to_copy);
            buffer->position() += to_copy;
        }

        /// Remember whether the file goes on past the sampling bound, so a row cut off by it is not
        /// mistaken for a structure mismatch (see the `data_is_truncated` parameter).
        prefix_is_truncated = !buffer->eof();
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Best-effort: the path may be a glob matching several files, or the file may have become
        /// unreadable since the failed attempt to insert it, or reading the prefix may exceed the memory
        /// limit. A diagnostic must not raise a new error, so it is Ok to ignore the exception here and
        /// simply skip the extra explanation.
        return {};
    }

    return getInsertDataSchemaMismatchDescription(prefix, format_name, expected_header, context, rows_reached_by_parser, prefix_is_truncated);
}

size_t getInsertDataPrefixCaptureLimitForDiagnostic(const ContextPtr & context)
{
    static constexpr size_t max_bytes_to_capture_for_diagnostic = 1_MiB;
    return std::min<size_t>(
        context->getSettingsRef()[Setting::input_format_max_bytes_to_read_for_schema_inference], max_bytes_to_capture_for_diagnostic);
}

void setInsertSchemaMismatchDiagnostic(
    IInputFormat & format,
    const ASTPtr & ast,
    const String & format_name,
    const Block & expected_header,
    const ContextPtr & context)
{
    format.setParseErrorDiagnosticProvider(
        [ast, format_name, expected_header, context](std::optional<size_t> rows_reached_by_parser) -> String
        {
            /// Only the inline part of the query can be re-read here. The streamed tail (network /
            /// HTTP body) is consumed while parsing and cannot be inspected a second time.
            const auto * insert = ast->as<ASTInsertQuery>();
            if (!insert || !insert->data)
                return {};
            return getInsertDataSchemaMismatchDescription(
                std::string_view(insert->data, insert->end - insert->data),
                format_name,
                expected_header,
                context,
                rows_reached_by_parser);
        });
}

PrefixCapturingReadBuffer::PrefixCapturingReadBuffer(ReadBuffer & in_, size_t max_bytes_to_capture_)
    : ReadBuffer(nullptr, 0), in(in_), max_bytes_to_capture(max_bytes_to_capture_)
{
    /// Adopt whatever `in` currently has buffered (possibly already prefetched, e.g. by an earlier
    /// eof() check), rather than assuming it starts out empty.
    working_buffer = in.buffer();
    pos = in.position();
    captureFromCurrentBuffer();
}

void PrefixCapturingReadBuffer::returnPositionToWrappedBuffer()
{
    if (working_buffer.begin() == in.buffer().begin() && working_buffer.end() == in.buffer().end())
        in.position() = pos;
}

void PrefixCapturingReadBuffer::captureFromCurrentBuffer()
{
    size_t available = static_cast<size_t>(working_buffer.end() - pos);
    std::lock_guard lock(capture_mutex);
    size_t to_copy = std::min(max_bytes_to_capture - captured.size(), available);
    captured.append(pos, to_copy);
    if (to_copy < available)
        prefix_truncated = true;
}

namespace
{

/// Whether every row of the format, except possibly the last row of the input, ends with a line break.
bool formatEndsRowsWithLineBreak(const String & format_name)
{
    static constexpr std::string_view prefixes[] = {
        "tabseparated", "tsv", "csv", "tskv", "customseparated", "jsoneachrow", "jsonl", "ndjson",
        "jsonstringseachrow", "jsoncompacteachrow", "jsoncompactstringseachrow", "lineasstring"};
    String name = Poco::toLower(format_name);
    /// `Raw`, `RawWithNames` and `RawWithNamesAndTypes` are spellings of `TabSeparatedRaw*`,
    /// but `RawBLOB` reads the whole input as one value.
    if (name == "raw" || name.starts_with("rawwithnames"))
        return true;
    return std::ranges::any_of(prefixes, [&](std::string_view prefix) { return name.starts_with(prefix); });
}

/// Whether `data` may end inside a quoted field read with the `CSV` escaping rule, where a line break
/// is a part of the value rather than the end of the row. `readCSVStringInto` accepts a quoted field
/// cut by the end of the data, so inference would see such an unfinished row as a complete short one.
/// A field is quoted only when its first character is an enabled quote character; a quote character
/// elsewhere in an unquoted field is literal, and an escaped quote inside a quoted field is doubled.
/// So follow the field and quotation state of `readCSVStringInto` through the data. Where that state
/// cannot be established exactly, the answer is "may end inside", which only suppresses the explanation:
/// a quote preceded by spaces or tabs at the start of a field (whether it opens a quoted field depends
/// on trimming and on the column type), a quote at the very end of the data (it may be the first half
/// of a doubled quote), and `CustomSeparated` or a custom `CSV` delimiter (multi-character delimiters
/// are not tracked here), where any enabled quote character makes the answer "may end inside".
bool mayEndInsideCSVQuotedField(std::string_view data, const String & format_name, const FormatSettings & format_settings)
{
    String name = Poco::toLower(format_name);
    const bool csv = name.starts_with("csv");
    const bool csv_escaping = csv
        || (name.starts_with("customseparated") && format_settings.custom.escaping_rule == FormatSettings::EscapingRule::CSV);
    if (!csv_escaping)
        return false;

    const auto & csv_settings = format_settings.csv;
    auto is_quote = [&](char c) { return (csv_settings.allow_double_quotes && c == '"') || (csv_settings.allow_single_quotes && c == '\''); };

    if (!csv || !csv_settings.custom_delimiter.empty())
        return std::ranges::any_of(data, is_quote);

    const char delimiter = csv_settings.delimiter;
    bool at_field_start = true;
    bool whitespace_at_field_start = false;
    char open_quote = 0;
    for (size_t i = 0; i < data.size(); ++i)
    {
        const char c = data[i];
        if (open_quote)
        {
            if (c != open_quote)
                continue;
            if (i + 1 == data.size())
                return true;
            if (data[i + 1] == open_quote)
            {
                ++i;
                continue;
            }
            /// The quoted field is closed; anything up to the next delimiter belongs to the same field.
            open_quote = 0;
        }
        else if (c == delimiter || c == '\n' || c == '\r')
        {
            at_field_start = true;
            whitespace_at_field_start = false;
        }
        else if (at_field_start && is_quote(c))
        {
            if (whitespace_at_field_start)
                return true;
            open_quote = c;
            at_field_start = false;
        }
        else if (at_field_start && (c == ' ' || c == '\t'))
        {
            whitespace_at_field_start = true;
        }
        else
        {
            at_field_start = false;
        }
    }
    return open_quote != 0;
}

/// Whether the line break at the end of `data` is escaped by a backslash. The `Escaped` rule
/// (`readEscapedStringIntoImpl`, used by `TSV` and others) reads a backslash followed by a literal line
/// break as a part of the value, so such a line break does not end the row. An even number of
/// backslashes escapes each other instead. Checked for every format, as it only suppresses the
/// explanation.
bool endsWithEscapedLineBreak(std::string_view data)
{
    if (!data.ends_with('\n'))
        return false;
    size_t backslashes = 0;
    for (size_t i = data.size() - 1; i > 0 && data[i - 1] == '\\'; --i)
        ++backslashes;
    return backslashes % 2 == 1;
}

}

PrefixCapturingReadBuffer::CapturedPrefix
PrefixCapturingReadBuffer::getCapturedPrefix(const String & format_name, const ContextPtr & context) const
{
    std::lock_guard lock(capture_mutex);
    /// Unless the end of the input has been seen, the capture ends where the bytes buffered so far end,
    /// which may be in the middle of a row: the parser can fail on an early field of a row before asking
    /// for the rest of it. Such an unfinished final row would look like a complete but short row to
    /// inference. In the formats with a row per line, a capture that does not end with a line break
    /// therefore may end inside a row. In the other formats an unfinished row usually makes inference
    /// fail instead, and a complete input commonly does not end with a line break there (`Values`,
    /// `Form`, the binary formats), so it cannot be told from a cut one. A trailing line break does not
    /// end a row when it is inside a quoted multiline `CSV` field or escaped by a backslash.
    bool may_end_inside_row = !reached_end_of_input && !captured.empty() && formatEndsRowsWithLineBreak(format_name)
        && (captured.back() != '\n' || endsWithEscapedLineBreak(captured)
            || mayEndInsideCSVQuotedField(captured, format_name, getFormatSettings(context)));
    return {captured, prefix_truncated || may_end_inside_row};
}

bool PrefixCapturingReadBuffer::nextImpl()
{
    in.position() = pos;
    bool res = in.next();
    working_buffer = in.buffer();
    pos = in.position();

    if (res)
    {
        captureFromCurrentBuffer();
    }
    else
    {
        std::lock_guard lock(capture_mutex);
        reached_end_of_input = true;
    }

    return res;
}

bool PrefixCapturingReadBuffer::poll(size_t timeout_microseconds)
{
    /// If the wrapper still has buffered bytes, a read will not block, so data is available now.
    if (hasPendingData())
        return true;

    /// Otherwise a read will pull from the wrapped buffer. Sync its position first — the wrapper
    /// advances `pos` as the format consumes bytes without moving the wrapped buffer's position until
    /// the next `nextImpl` — so the wrapped buffer's own `available()` check reflects the truly
    /// unconsumed bytes rather than a stale range, then delegate the readiness check to it.
    in.position() = pos;
    return in.poll(timeout_microseconds);
}

String getInputFormatNameFromASTInsertQuery(const ASTPtr & ast, const ContextPtr & context)
{
    const auto * ast_insert_query = ast->as<ASTInsertQuery>();
    if (!ast_insert_query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query requires data to insert, but it is not INSERT query");

    const Settings & settings = context->getSettingsRef();
    if (!settings[Setting::input_format].value.empty())
        return settings[Setting::input_format].value;
    if (!settings[Setting::format].value.empty())
        return settings[Setting::format].value;
    return ast_insert_query->format;
}

InputFormatPtr getInputFormatFromASTInsertQuery(
    const ASTPtr & ast,
    bool with_buffers,
    const Block & header,
    ContextPtr context,
    const ASTPtr & input_function)
{
    /// get ast query
    const auto * ast_insert_query = ast->as<ASTInsertQuery>();

    if (!ast_insert_query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query requires data to insert, but it is not INSERT query");

    if (ast_insert_query->infile && context->getApplicationType() == Context::ApplicationType::SERVER)
        throw Exception(ErrorCodes::UNKNOWN_TYPE_OF_QUERY, "Query has infile and was send directly to server");

    const Settings & settings = context->getSettingsRef();
    const String resolved_format = getInputFormatNameFromASTInsertQuery(ast, context);

    if (resolved_format.empty())
    {
        if (input_function)
            throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "FORMAT must be specified for function input()");
        throw Exception(ErrorCodes::LOGICAL_ERROR, "INSERT query requires format to be set");
    }

    /// Note whether the insert has a streamed tail *before* building the read buffer:
    /// `getReadBufferFromASTInsertQuery` consumes and resets `ASTInsertQuery::tail`.
    const bool has_streamed_tail = ast_insert_query->tail != nullptr;

    std::unique_ptr<ReadBuffer> input_buffer = with_buffers
        ? getReadBufferFromASTInsertQuery(ast, context)
        : std::make_unique<EmptyReadBuffer>();

    /// The parse-error diagnostic re-reads the inline data of the query (`ASTInsertQuery::data`) to infer
    /// its structure. That is only possible, and only sufficient, when all of the data is inline: as soon
    /// as any of it arrives as a streamed tail (network / HTTP body), those bytes are consumed while
    /// parsing and cannot be inspected a second time, and re-reading only the inline prefix would infer
    /// the structure from an incomplete sample. This covers the tail-only path — the synchronous fallback
    /// of an async insert whose payload exceeded `async_insert_max_data_size` (`executeQuery` moves the
    /// payload out of `ASTInsertQuery::data` into `tail` and nulls `data`) — as well as the mixed path
    /// where the HTTP `query` parameter carries an inline prefix (so `data` is non-null) and the failing
    /// row arrives in the request body (the `tail`). Whenever a tail is present (or there is no inline
    /// data at all), capture a bounded prefix of the bytes as they stream through instead, mirroring the
    /// client stdin path.
    const bool capture_prefix_for_diagnostic
        = with_buffers && !input_function && (has_streamed_tail || !ast_insert_query->data);
    std::unique_ptr<PrefixCapturingReadBuffer> capturing_buffer;
    if (capture_prefix_for_diagnostic)
    {
        /// Unlike the inline (`ASTInsertQuery::data`) and INFILE paths — where the data is re-read only on
        /// the error path — a streamed insert (network / HTTP body / stdin) is consumed while parsing and
        /// cannot be re-read, so the prefix has to be captured eagerly, on every insert, including the ones
        /// that succeed; see getInsertDataPrefixCaptureLimitForDiagnostic for why the capture is bounded.
        capturing_buffer = std::make_unique<PrefixCapturingReadBuffer>(*input_buffer, getInsertDataPrefixCaptureLimitForDiagnostic(context));
    }

    ReadBuffer & format_input = capturing_buffer ? static_cast<ReadBuffer &>(*capturing_buffer) : *input_buffer;

    /// Create a source from input buffer using format from query
    auto format = context->getInputFormat(resolved_format, format_input, header,
                                          settings[Setting::max_insert_block_size], std::nullopt,
                                          settings[Setting::max_insert_block_size_bytes],
                                          settings[Setting::min_insert_block_size_rows],
                                          settings[Setting::min_insert_block_size_bytes]);

    /// The format reads from the wrapper (when present), which references the wrapped buffer, so both must
    /// be kept alive by the format. Moving the `unique_ptr`s does not move the buffer objects themselves,
    /// so the reference held by the format and `captured_prefix_buffer` below stay valid.
    const PrefixCapturingReadBuffer * captured_prefix_buffer = capturing_buffer.get();
    format->addBuffer(std::move(input_buffer));
    if (capturing_buffer)
        format->addBuffer(std::move(capturing_buffer));

    /// Attach a lazy diagnostic used only if parsing the inserted data fails. Skipped for the
    /// input() table function, whose data comes from a separate source.
    if (with_buffers && !input_function)
    {
        if (captured_prefix_buffer)
            format->setParseErrorDiagnosticProvider(
                [captured_prefix_buffer, expected_header = header, format_name = resolved_format, context](
                    std::optional<size_t> rows_reached_by_parser) -> String
                {
                    const auto prefix = captured_prefix_buffer->getCapturedPrefix(format_name, context);
                    return getInsertDataSchemaMismatchDescription(
                        prefix.data,
                        format_name,
                        expected_header,
                        context,
                        rows_reached_by_parser,
                        prefix.truncated);
                });
        else
            format->setParseErrorDiagnosticProvider(
                [ast, expected_header = header, format_name = resolved_format, context](
                    std::optional<size_t> rows_reached_by_parser) -> String
                {
                    const auto * insert = ast->as<ASTInsertQuery>();
                    if (!insert || !insert->data)
                        return {};
                    return getInsertDataSchemaMismatchDescription(
                        std::string_view(insert->data, insert->end - insert->data),
                        format_name,
                        expected_header,
                        context,
                        rows_reached_by_parser);
                });
    }

    return format;
}

Pipe getSourceFromInputFormat(
    InputFormatPtr format,
    const std::shared_ptr<ColumnsDescription> & columns,
    ContextPtr context,
    const ASTPtr & input_function)
{
    Pipe pipe(format);

    if (context->getSettingsRef()[Setting::input_format_defaults_for_omitted_fields] && !input_function)
    {
        if (columns && columns->hasDefaults())
        {
            pipe.addSimpleTransform([&](const SharedHeader & cur_header)
            {
                return std::make_shared<AddingDefaultsTransform>(cur_header, *columns, *format, context);
            });
        }
    }

    return pipe;
}

Pipe getSourceFromASTInsertQuery(
    const ASTPtr & ast,
    bool with_buffers,
    const Block & header,
    ContextPtr context,
    const ASTPtr & input_function)
{
    auto format = getInputFormatFromASTInsertQuery(ast, with_buffers, header, context, input_function);
    /// The columns of the destination, which can be a table function, saved in the context by `InterpreterInsertQuery`.
    return getSourceFromInputFormat(std::move(format), context->getInsertionTableColumnsDescription(), context, input_function);
}

std::unique_ptr<ReadBuffer> getReadBufferFromASTInsertQuery(const ASTPtr & ast, const ContextPtr & context)
{
    const auto * insert_query = ast->as<ASTInsertQuery>();
    if (!insert_query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query requires data to insert, but it is not INSERT query");

    if (insert_query->infile)
    {
        /// Checked here, before the file is opened: the asynchronous insert queue reads the data without the format check above.
        if (context->getApplicationType() == Context::ApplicationType::SERVER)
            throw Exception(ErrorCodes::UNKNOWN_TYPE_OF_QUERY, "Query has infile and was send directly to server");

        /// Data can be from infile
        const auto & in_file_node = insert_query->infile->as<ASTLiteral &>();
        const auto in_file = in_file_node.value.safeGet<std::string>();

        /// It can be compressed and compression method maybe specified in query
        std::string compression_method;
        if (insert_query->compression)
        {
            const auto & compression_method_node = insert_query->compression->as<ASTLiteral &>();
            compression_method = compression_method_node.value.safeGet<std::string>();
        }

        /// Otherwise, it will be detected from file name automatically (by chooseCompressionMethod)
        /// Buffer for reading from file is created and wrapped with appropriate compression method
        return wrapReadBufferWithCompressionMethod(
            std::make_unique<ReadBufferFromFile>(in_file), chooseCompressionMethod(in_file, compression_method),
            /*zstd_window_log_max=*/ 0, context->getSettingsRef()[Setting::snappy_mode]);
    }

    ConcatReadBuffer::Buffers buffers;
    if (insert_query->data)
    {
        /// Data could be in parsed (ast_insert_query.data) and in not parsed yet (input_buffer_tail_part) part of query.
        auto ast_buffer = std::make_unique<ReadBufferFromMemory>(
            insert_query->data, insert_query->end - insert_query->data);

        buffers.emplace_back(std::move(ast_buffer));
    }

    /// tail does not possess the input buffer
    if (insert_query->tail)
    {
        buffers.emplace_back(wrapReadBufferPointer(insert_query->tail));
        insert_query->tail.reset();
    }

    chassert(!buffers.empty());
    return std::make_unique<ConcatReadBuffer>(std::move(buffers));
}

}
