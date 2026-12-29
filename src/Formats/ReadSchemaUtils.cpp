#include <Core/Block.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/UTFConvertingReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Processors/Formats/AggregateFunctionStatesFromValuesInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Port.h>
#include <Storages/IStorage.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <cstring>
#include <ranges>
#include <stdexcept>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 input_format_max_rows_to_read_for_schema_inference;
    extern const SettingsUInt64 input_format_max_bytes_to_read_for_schema_inference;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsUInt64 input_format_allow_errors_num;
    extern const SettingsFloat input_format_allow_errors_ratio;
    extern const SettingsString schema_inference_hints;
}

namespace ErrorCodes
{
    extern const int EMPTY_DATA_PASSED;
    extern const int BAD_ARGUMENTS;
    extern const int ONLY_NULLS_WHILE_READING_SCHEMA;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int CANNOT_DETECT_FORMAT;
    extern const int TYPE_MISMATCH;
    extern const int LOGICAL_ERROR;
}

static std::optional<NamesAndTypesList> getOrderedColumnsList(const NamesAndTypesList & columns_list, const Names & columns_order_hint)
{
    if (columns_list.size() != columns_order_hint.size())
        return {};

    UnorderedMapWithMemoryTracking<String, DataTypePtr> available_columns;
    for (const auto & [name, type] : columns_list)
        available_columns.emplace(name, type);

    NamesAndTypesList res;
    for (const auto & name : columns_order_hint)
    {
        auto it = available_columns.find(name);
        if (it == available_columns.end())
            return {};

        res.emplace_back(name, it->second);
    }
    return res;
}

/// Whether the columns that are in the column list of an `INSERT` go in the order of that list. The other columns are ignored.
static bool followInsertList(const Names & columns, const Names & insert_columns)
{
    UnorderedMapWithMemoryTracking<String, size_t> positions;
    for (const auto & name : insert_columns)
        positions.emplace(name, positions.size());

    auto listed_columns = columns | std::views::filter([&](const String & name) { return positions.contains(name); });
    return std::ranges::is_sorted(listed_columns, {}, [&](const String & name) { return positions.at(name); });
}

/// Some formats like CSVWithNames can contain empty column names. We don't support empty column names and further processing can fail with an exception. Let's just remove columns with empty names from the structure.
static void removeColumnsWithEmptyNames(NamesAndTypesList & names_and_types)
{
    names_and_types.erase(
        std::remove_if(names_and_types.begin(), names_and_types.end(), [](const NameAndTypePair & pair) { return pair.name.empty(); }),
        names_and_types.end());
}

/// Returns the hints from `schema_inference_hints` that must be applied to the schema read in this format, see
/// `ISchemaReader::needSchemaInferenceHintsApplied`. Returns nothing if there are no hints, or if the format doesn't need them.
static std::optional<ColumnsDescription> getSchemaInferenceHintsToApply(
    const String & format_name,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context)
{
    String hints_str;
    if (format_settings)
        hints_str = format_settings->schema_inference_hints;
    else
        hints_str = context->getSettingsRef()[Setting::schema_inference_hints];

    if (hints_str.empty())
        return {};

    /// The schema can come from the schema cache, without a schema reader. Create a schema reader without data,
    /// like for its other stateless methods at the end of `readSchemaFromFormatImpl`.
    const auto & format_factory = FormatFactory::instance();
    if (!format_factory.checkIfFormatHasSchemaReader(format_name))
        return {};

    EmptyReadBuffer empty;
    if (!format_factory.getSchemaReader(format_name, empty, context, format_settings)->needSchemaInferenceHintsApplied())
        return {};

    ColumnsDescription hints;
    String hints_parsing_error;
    if (!tryParseColumnsListFromString(hints_str, hints, context, hints_parsing_error))
    {
        LOG_WARNING(
            getLogger("SchemaInference"), "Couldn't parse schema inference hints: {}. This setting will be ignored", hints_parsing_error);
        return {};
    }

    return hints;
}

/// The schema is put into the schema cache before the hints are applied, so the cache keeps the types from the data.
/// Like in the schema readers that apply the hints themselves, hints for columns that are not in the data are ignored.
static void applySchemaInferenceHints(NamesAndTypesList & names_and_types, const ColumnsDescription & hints)
{
    for (auto & column : names_and_types)
    {
        if (const auto * hint = hints.tryGet(column.name))
            column = NameAndTypePair(column.name, hint->type);
    }
}

static bool isRetryableSchemaInferenceError(int code)
{
    return code == ErrorCodes::EMPTY_DATA_PASSED || code == ErrorCodes::ONLY_NULLS_WHILE_READING_SCHEMA;
}

/// Order of formats to try in automatic format detection.
/// If we can successfully detect some format, we won't try next ones.
static const VectorWithMemoryTracking<String> & getFormatsOrderForDetection()
{
    static const VectorWithMemoryTracking<String> formats_order =
    {
        "Parquet",
        "ORC",
        "Arrow",
        "ArrowStream",
        "Avro",
        "AvroConfluent",
        "Npy",
        "Native",
        "BSONEachRow",
        "Values",
        "JSONObjectEachRow",
        "JSONColumns",
        "JSONCompactColumns",
        "JSONCompact",
        "JSON",
        "TSKV",
    };

    return formats_order;
}

/// The set of similar formats to try in automatic format detection.
/// We will try all formats from this set and then choose the best one
/// according to inferred schema.
static const VectorWithMemoryTracking<String> & getSimilarFormatsSetForDetection()
{
    static const VectorWithMemoryTracking<String> formats_order =
    {
        "TSV",
        "CSV",
    };

    return formats_order;
}

static std::pair<ColumnsDescription, String> readSchemaFromFormatImpl(
    std::optional<String> format_name,
    const std::optional<FormatSettings> & format_settings,
    IReadBufferIterator & read_buffer_iterator,
    const ContextPtr & context,
    bool structure_is_required)
try
{
    FormatFactory & format_factory = FormatFactory::instance();

    NamesAndTypesList names_and_types;
    SchemaInferenceMode mode = context->getSettingsRef()[Setting::schema_inference_mode];
    if (format_name && mode == SchemaInferenceMode::UNION && !format_factory.checkIfFormatSupportsSubsetOfColumns(*format_name, context, format_settings))
    {
        String additional_message;
        /// Better exception message for WithNames(AndTypes) formats.
        if (format_name->ends_with("WithNames") || format_name->ends_with("WithNamesAndTypes"))
            additional_message = " (formats -WithNames(AndTypes) support reading subset of columns only when setting input_format_with_names_use_header is enabled)";

        throw Exception(ErrorCodes::BAD_ARGUMENTS, "UNION schema inference mode is not supported for format {}, because it doesn't support reading subset of columns{}", *format_name, additional_message);
    }

    if (format_name && format_factory.checkIfFormatHasExternalSchemaReader(*format_name))
    {
        auto external_schema_reader = format_factory.getExternalSchemaReader(*format_name, context, format_settings);
        try
        {
            return {ColumnsDescription(external_schema_reader->readSchema()), *format_name};
        }
        catch (Exception & e)
        {
            e.addMessage(
                fmt::format("The table structure cannot be extracted from a {} format file. You can specify the structure manually", *format_name));
            throw;
        }
    }

    if (!format_name || format_factory.checkIfFormatHasSchemaReader(*format_name))
    {
        IReadBufferIterator::Data iterator_data;
        VectorWithMemoryTracking<std::pair<NamesAndTypesList, String>> schemas_for_union_mode;
        /// Whether some file had columns with empty names, which are removed before the schemas are merged in UNION mode.
        bool removed_columns_with_empty_names = false;
        std::string exception_messages;
        size_t max_rows_to_read = format_settings ? format_settings->max_rows_to_read_for_schema_inference
                                                  : context->getSettingsRef()[Setting::input_format_max_rows_to_read_for_schema_inference];
        size_t max_bytes_to_read = format_settings ? format_settings->max_bytes_to_read_for_schema_inference
                                                   : context->getSettingsRef()[Setting::input_format_max_bytes_to_read_for_schema_inference];
        size_t iterations = 0;
        while (true)
        {
            /// When we finish working with current buffer we should put it back to iterator.
            SCOPE_EXIT(if (iterator_data.buf) read_buffer_iterator.setPreviousReadBuffer(std::move(iterator_data.buf)));
            bool is_eof = false;
            try
            {
                iterator_data = read_buffer_iterator.next();

                /// Read buffer iterator can determine the data format if it's unknown.
                /// For example by scanning schema cache or by finding new file with format extension.
                if (!format_name && iterator_data.format_name)
                {
                    format_name = *iterator_data.format_name;
                    read_buffer_iterator.setFormatName(*iterator_data.format_name);
                }

                if (iterator_data.cached_columns)
                {
                    /// If we have schema in cache, we must also know the format.
                    if (!format_name)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Schema from cache was returned, but format name is unknown");

                    if (mode == SchemaInferenceMode::DEFAULT)
                    {
                        /// Both cache writers below already drop empty names, so normally there is nothing to remove here.
                        /// The schema is cached before the schema inference hints are applied to it.
                        auto hints = getSchemaInferenceHintsToApply(*format_name, format_settings, context);
                        if (!hints && !iterator_data.cached_columns->has(""))
                            return {*iterator_data.cached_columns, *format_name};

                        auto cached_names_and_types = iterator_data.cached_columns->getAll();
                        removeColumnsWithEmptyNames(cached_names_and_types);
                        if (hints)
                            applySchemaInferenceHints(cached_names_and_types, *hints);
                        return {ColumnsDescription(cached_names_and_types), *format_name};
                    }

                    schemas_for_union_mode.emplace_back(iterator_data.cached_columns->getAll(), read_buffer_iterator.getLastFilePath());
                    continue;
                }

                if (!iterator_data.buf)
                    break;

                /// We just want to check for eof, but eof() can be pretty expensive.
                /// So we use getFileSize() when available, which has better worst case.
                /// (For remote files, typically eof() would read 1 MB from S3, which may be much
                ///  more than what the schema reader and even data reader will read).
                auto size = tryGetFileSizeFromReadBuffer(*iterator_data.buf);
                if (size.has_value())
                    is_eof = *size == 0;
                else
                    is_eof = iterator_data.buf->eof();
            }
            catch (Exception & e)
            {
                if (format_name)
                    e.addMessage(fmt::format("The table structure cannot be extracted from a {} format file. You can specify the structure manually", *format_name));
                else
                    e.addMessage("The data format cannot be detected by the contents of the files. You can specify the format manually");
                throw;
            }
            catch (...)
            {
                auto exception_message = getCurrentExceptionMessage(false);
                if (format_name)
                    throw Exception(
                        ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                        "The table structure cannot be extracted from a {} format file:\n{}.\nYou can specify the structure manually",
                        *format_name,
                        exception_message);

                throw Exception(
                    ErrorCodes::CANNOT_DETECT_FORMAT,
                    "The data format cannot be detected by the contents of the files:\n{}.\nYou can specify the format manually",
                    exception_message);
            }

            ++iterations;

            if (is_eof)
            {
                String exception_message;
                if (format_name)
                    exception_message = fmt::format("The table structure cannot be extracted from a {} format file: the file is empty", *format_name);
                else
                    exception_message = fmt::format("The data format cannot be detected by the contents of the files: the file is empty");

                if (mode == SchemaInferenceMode::UNION)
                {
                    if (!format_name)
                        throw Exception(ErrorCodes::CANNOT_DETECT_FORMAT, "The data format cannot be detected by the contents of the files: the file is empty. You can specify the format manually");

                    throw Exception(ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE, "{}. You can specify the structure manually", exception_message);
                }

                if (!exception_messages.empty())
                    exception_messages += "\n";
                exception_messages += exception_message;
                continue;
            }

            std::unique_ptr<PeekableReadBuffer> peekable_buf; /// Can be used in format detection. Should be destroyed after schema reader.

            if (format_name)
            {
                if (!format_factory.checkIfFormatHasSchemaReader(*format_name))
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "{} file format doesn't support schema inference. You must specify the structure manually",
                        *format_name);
                }
                SchemaReaderPtr schema_reader;
                auto schema_reader_settings = format_settings;
                if (!schema_reader_settings)
                    schema_reader_settings = getFormatSettings(context);
                schema_reader_settings->log_full_buffer_fallback_during_schema_inference = true;

                try
                {
                    schema_reader = format_factory.getSchemaReader(*format_name, *iterator_data.buf, context, schema_reader_settings);
                    schema_reader->setMaxRowsAndBytesToRead(max_rows_to_read, max_bytes_to_read);
                    names_and_types = schema_reader->readSchema();
                    auto num_rows = schema_reader->readNumberOrRows();
                    if (num_rows)
                        read_buffer_iterator.setNumRowsToLastFile(*num_rows);

                    /// A cache hit skips the checks below, so the cache must hold the same filtered structure this function returns.
                    auto columns_to_cache = names_and_types;
                    removeColumnsWithEmptyNames(columns_to_cache);
                    removed_columns_with_empty_names |= columns_to_cache.size() != names_and_types.size();
                    if (!columns_to_cache.empty())
                        read_buffer_iterator.setSchemaToLastFile(ColumnsDescription(columns_to_cache));

                    /// In default mode, we finish when schema is inferred successfully from any file.
                    if (mode == SchemaInferenceMode::DEFAULT)
                        break;

                    schemas_for_union_mode.emplace_back(columns_to_cache, read_buffer_iterator.getLastFilePath());
                }
                catch (...)
                {
                    auto exception_message = getCurrentExceptionMessage(false);
                    if (schema_reader && mode == SchemaInferenceMode::DEFAULT)
                    {
                        size_t rows_read = schema_reader->getNumRowsRead();
                        chassert(rows_read <= max_rows_to_read);
                        max_rows_to_read -= schema_reader->getNumRowsRead();
                        size_t bytes_read = std::max(iterator_data.buf->count(), schema_reader->getNumBytesRead());
                        /// We could exceed max_bytes_to_read a bit to complete row parsing.
                        max_bytes_to_read -= std::min(bytes_read, max_bytes_to_read);
                        if (rows_read != 0 && (max_rows_to_read == 0 || max_bytes_to_read == 0))
                        {
                            exception_message
                                += "\nTo increase the maximum number of rows/bytes to read for structure determination, use setting "
                                   "input_format_max_rows_to_read_for_schema_inference/input_format_max_bytes_to_read_for_schema_inference";
                            if (!exception_messages.empty())
                                exception_messages += "\n";
                            exception_messages += exception_message;
                            break;
                        }
                    }

                    if (mode == SchemaInferenceMode::UNION || !isRetryableSchemaInferenceError(getCurrentExceptionCode()))
                    {
                        throw Exception(
                            ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                            "The table structure cannot be extracted from a {} format file. "
                            "Error:\n{}.\nYou can specify the structure manually",
                            *format_name,
                            exception_message);
                    }

                    if (!exception_messages.empty())
                        exception_messages += "\n";
                    exception_messages += exception_message;
                }
            }
            else
            {
                /// If the format is unknown we try some formats in order and try to apply their schema readers.
                /// If we can successfully infer the schema in some format, most likely we can use this format to read this data.

                /// If read_buffer_iterator supports recreation of last buffer, we will recreate it for
                /// each format. Otherwise we will use PeekableReadBuffer and will rollback to the
                /// beginning of the file before each format. Using PeekableReadBuffer can lead
                /// to high memory usage as it will save all the read data from the beginning of the file,
                /// especially it will be noticeable for formats like Parquet/ORC/Arrow that do seeks to the
                /// end of file.
                bool support_buf_recreation = read_buffer_iterator.supportsLastReadBufferRecreation();
                if (!support_buf_recreation)
                {
                    peekable_buf = std::make_unique<PeekableReadBuffer>(*iterator_data.buf);
                    peekable_buf->setCheckpoint();
                }

                /// First, try some formats in order. If we successfully inferred the schema for any format,
                /// we will use this format.
                for (const auto & format_to_detect : getFormatsOrderForDetection())
                {
                    try
                    {
                        SchemaReaderPtr schema_reader = format_factory.getSchemaReader(format_to_detect, support_buf_recreation ? *iterator_data.buf : *peekable_buf, context, format_settings);
                        schema_reader->setMaxRowsAndBytesToRead(max_rows_to_read, max_bytes_to_read);
                        names_and_types = schema_reader->readSchema();
                        if (names_and_types.empty())
                            continue;

                        /// We successfully inferred schema from this file using current format.
                        format_name = format_to_detect;
                        read_buffer_iterator.setFormatName(format_to_detect);

                        auto num_rows = schema_reader->readNumberOrRows();
                        if (num_rows)
                            read_buffer_iterator.setNumRowsToLastFile(*num_rows);

                        break;
                    }
                    catch (const std::exception &)
                    {
                        /// We failed to infer the schema for this format.
                        /// Recreate read buffer or rollback to the beginning of the data
                        /// before trying next format.
                        if (support_buf_recreation)
                        {
                            read_buffer_iterator.setPreviousReadBuffer(std::move(iterator_data.buf));
                            iterator_data.buf = read_buffer_iterator.recreateLastReadBuffer();
                        }
                        else
                        {
                            peekable_buf->rollbackToCheckpoint();
                        }
                    }
                }

                /// If no format was detected from first set of formats, we try second set.
                /// In this set formats are similar and it can happen that data matches some of them.
                /// We try to infer schema for all of the formats from this set and then choose the best
                /// one according to the inferred schema.
                if (!format_name)
                {
                    /// These text formats accept almost any bytes, so binary data (e.g. the `.dbf` table of a shapefile)
                    /// would be detected as one of them with meaningless columns. Text has no zero bytes: if the start
                    /// of the data has one, don't try them. Only a prefix is checked: a memory-mapped file is one buffer
                    /// with all of its data.
                    static constexpr size_t max_bytes_to_check_for_zero_byte = DBMS_DEFAULT_BUFFER_SIZE;
                    ReadBuffer & detection_buf = support_buf_recreation ? *iterator_data.buf : *peekable_buf;
                    bool has_zero_byte = !detection_buf.eof()
                        && memchr(detection_buf.position(), 0, std::min(detection_buf.available(), max_bytes_to_check_for_zero_byte)) != nullptr;

                    if (has_zero_byte)
                    {
                        const FormatSettings resolved_settings = format_settings ? *format_settings : getFormatSettings(context);
                        const size_t avail = detection_buf.available();
                        const auto * raw = reinterpret_cast<const uint8_t *>(detection_buf.position());
                        const bool has_utf16_or_utf32_bom = (avail >= 2 && ((raw[0] == 0xFF && raw[1] == 0xFE) || (raw[0] == 0xFE && raw[1] == 0xFF)))
                            || (avail >= 4 && raw[0] == 0x00 && raw[1] == 0x00 && raw[2] == 0xFE && raw[3] == 0xFF);

                        /// UTF-16 and UTF-32 ASCII text contains NUL bytes before BOM conversion; check
                        /// for NUL bytes in the decoded UTF-8 prefix instead so auto-detection still works
                        /// for `TSV`/`CSV` while keeping binary NUL rejection intact.
                        if (resolved_settings.detect_utf_bom && has_utf16_or_utf32_bom)
                        {
                            try
                            {
                                UTFConvertingReadBuffer utf_buf(detection_buf, resolved_settings.utf_replace_invalid_sequences);
                                has_zero_byte = !utf_buf.eof()
                                    && memchr(utf_buf.position(), 0, std::min(utf_buf.available(), max_bytes_to_check_for_zero_byte)) != nullptr;
                            }
                            catch (const std::exception &) // NOLINT(bugprone-empty-catch)
                            {
                                has_zero_byte = true;
                            }

                            if (support_buf_recreation)
                            {
                                read_buffer_iterator.setPreviousReadBuffer(std::move(iterator_data.buf));
                                iterator_data.buf = read_buffer_iterator.recreateLastReadBuffer();
                            }
                            else
                            {
                                peekable_buf->rollbackToCheckpoint();
                            }
                        }
                    }

                    static const VectorWithMemoryTracking<String> no_formats;
                    UnorderedMapWithMemoryTracking<String, NamesAndTypesList> format_to_schema;
                    const auto & formats_set_to_detect = has_zero_byte ? no_formats : getSimilarFormatsSetForDetection();
                    for (size_t i = 0; i != formats_set_to_detect.size(); ++i)
                    {
                        try
                        {
                            SchemaReaderPtr schema_reader = format_factory.getSchemaReader(
                                formats_set_to_detect[i], support_buf_recreation ? *iterator_data.buf : *peekable_buf, context, format_settings);
                            schema_reader->setMaxRowsAndBytesToRead(max_rows_to_read, max_bytes_to_read);
                            auto tmp_names_and_types = schema_reader->readSchema();
                            /// If schema was inferred successfully for this format, remember it and try next format.
                            if (!tmp_names_and_types.empty())
                                format_to_schema[formats_set_to_detect[i]] = tmp_names_and_types;
                        }
                        catch (const std::exception &) // NOLINT(bugprone-empty-catch)
                        {
                            /// Try next format.
                        }

                        if (i != formats_set_to_detect.size() - 1)
                        {
                            if (support_buf_recreation)
                            {
                                read_buffer_iterator.setPreviousReadBuffer(std::move(iterator_data.buf));
                                iterator_data.buf = read_buffer_iterator.recreateLastReadBuffer();
                            }
                            else
                            {
                                peekable_buf->rollbackToCheckpoint();
                            }
                        }
                    }

                    /// We choose the format with larger number of columns in inferred schema.
                    size_t max_number_of_columns = 0;
                    for (const auto & [format_to_detect, schema] : format_to_schema)
                    {
                        if (schema.size() > max_number_of_columns)
                        {
                            names_and_types = schema;
                            format_name = format_to_detect;
                            max_number_of_columns = schema.size();
                        }
                    }

                    if (format_name)
                        read_buffer_iterator.setFormatName(*format_name);
                }

                NamesAndTypesList columns_to_cache;
                if (format_name)
                {
                    columns_to_cache = names_and_types;
                    removeColumnsWithEmptyNames(columns_to_cache);
                    removed_columns_with_empty_names |= columns_to_cache.size() != names_and_types.size();
                    if (!columns_to_cache.empty())
                        read_buffer_iterator.setSchemaToLastFile(ColumnsDescription(columns_to_cache));
                }

                if (mode == SchemaInferenceMode::UNION)
                {
                    /// For UNION mode we need to know the schema of each file,
                    /// if we failed to detect the format, we failed to detect the schema of this file
                    /// in any format. It doesn't make sense to continue.
                    if (!format_name)
                        throw Exception(ErrorCodes::CANNOT_DETECT_FORMAT, "The data format cannot be detected by the contents of the files. You can specify the format manually");

                    schemas_for_union_mode.emplace_back(columns_to_cache, read_buffer_iterator.getLastFilePath());
                }

                if (format_name && mode == SchemaInferenceMode::DEFAULT)
                    break;
            }
        }

        if (!format_name)
            throw Exception(ErrorCodes::CANNOT_DETECT_FORMAT, "The data format cannot be detected by the contents of the files. You can specify the format manually");

        if (!format_factory.checkIfFormatHasSchemaReader(*format_name))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "{} file format doesn't support schema inference. You must specify the structure manually",
                *format_name);
        }

        /// We need some stateless methods of ISchemaReader, but during reading schema we
        /// could not even create a schema reader (for example when we got schema from cache).
        /// Let's create stateless schema reader from empty read buffer.
        EmptyReadBuffer empty;
        SchemaReaderPtr stateless_schema_reader = format_factory.getSchemaReader(*format_name, empty, context, format_settings);

        auto hints = getSchemaInferenceHintsToApply(*format_name, format_settings, context);

        if (mode == SchemaInferenceMode::UNION)
        {
            Names names_order; /// Try to save original columns order;
            UnorderedMapWithMemoryTracking<String, DataTypePtr> names_to_types;

            for (const auto & [file_schema, file_name] : schemas_for_union_mode)
            {
                /// Apply the hints to the schema of each file, so that a hinted column gets the same type
                /// from all files, even if they store different types for it.
                NamesAndTypesList schema = file_schema;
                if (hints)
                    applySchemaInferenceHints(schema, *hints);

                for (const auto & [name, type] : schema)
                {
                    auto it = names_to_types.find(name);
                    if (it == names_to_types.end())
                    {
                        names_order.push_back(name);
                        names_to_types[name] = type;
                    }
                    else
                    {
                        /// We already have column with such name.
                        /// Check if types are the same.
                        if (!type->equals(*it->second))
                        {
                            /// If types are not the same, try to transform them according
                            /// to the format to find common type.
                            auto new_type_copy = type;
                            stateless_schema_reader->transformTypesFromDifferentFilesIfNeeded(it->second, new_type_copy);

                            /// If types are not the same after transform, we cannot do anything, throw an exception.
                            if (!it->second->equals(*new_type_copy))
                                throw Exception(
                                    ErrorCodes::TYPE_MISMATCH,
                                    "Automatically inferred type {} for column '{}'{} differs from type inferred from previous files: {}",
                                    type->getName(),
                                    name,
                                    file_name.empty() ? "" : " in file " + file_name,
                                    it->second->getName());
                        }
                    }
                }
            }

            names_and_types.clear();
            for (const auto & name : names_order)
                names_and_types.emplace_back(name, names_to_types[name]);
        }

        /// An empty merge in UNION mode can also mean that the files had only columns with empty names.
        /// It is checked below, after the columns with empty names are removed in the DEFAULT mode too.
        const bool only_empty_names_in_union_mode = mode == SchemaInferenceMode::UNION && removed_columns_with_empty_names;

        if (names_and_types.empty() && !only_empty_names_in_union_mode)
        {
            /// A schema reader returns an empty schema without an error, for example when a
            /// `*_skip_columns_with_unsupported_types_in_schema_inference` setting skipped every column.
            if (!exception_messages.empty())
                exception_messages += "\n";
            exception_messages += "The schema has no columns. If the data has columns, the format may not support any of "
                                  "their types, and a `*_skip_columns_with_unsupported_types_in_schema_inference` setting "
                                  "may have skipped all of them";

            if (iterations <= 1)
            {
                throw Exception(
                    ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                    "The table structure cannot be extracted from a {} format file. "
                    "Error:\n{}.\nYou can specify the structure manually",
                    *format_name,
                    exception_messages);
            }

            throw Exception(
                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                "All attempts to extract table structure from files failed. "
                "Errors:\n{}\nYou can specify the structure manually",
                exception_messages);
        }

        /// If we have "INSERT SELECT" query then try to order
        /// columns as they are ordered in table schema for formats
        /// without strict column order (like JSON and TSKV).
        /// It will allow to execute simple data loading with query
        /// "INSERT INTO table SELECT * FROM ..."
        const auto & insertion_table = context->getInsertionTable();
        if (!stateless_schema_reader->hasStrictOrderOfColumns() && !insertion_table.empty())
        {
            auto storage = DatabaseCatalog::instance().getTable(insertion_table, context);
            auto metadata = storage->getInMemoryMetadataPtr(context, false);
            auto names_in_storage = metadata->getColumns().getNamesOfPhysical();
            auto ordered_list = getOrderedColumnsList(names_and_types, names_in_storage);
            /// The `INSERT` matches the columns by position with its list. If the file has the order of the list and the table does not, keep it.
            const auto & insert_columns = context->getInsertionTableColumnNames();
            const bool keep_file_order = insert_columns && !followInsertList(names_in_storage, *insert_columns)
                && followInsertList(names_and_types.getNames(), *insert_columns);
            if (ordered_list && !keep_file_order)
                names_and_types = *ordered_list;
        }

        removeColumnsWithEmptyNames(names_and_types);

        if (structure_is_required && names_and_types.empty())
            throw Exception(
                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                "The table structure cannot be extracted from a {} format file: all inferred column names are empty. "
                "You can specify the structure manually",
                *format_name);

        /// In the UNION mode the hints are already applied to the schema of each file.
        if (hints && mode == SchemaInferenceMode::DEFAULT)
            applySchemaInferenceHints(names_and_types, *hints);

        return {ColumnsDescription(names_and_types), *format_name};
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "{} file format doesn't support schema inference. You must specify the structure manually",
        *format_name);
}
catch (Exception & e)
{
    auto file_path = read_buffer_iterator.getLastFilePath();
    if (!file_path.empty())
        e.addMessage(fmt::format("(in file/uri {})", file_path));
    throw;
}

ColumnsDescription readSchemaFromFormat(
    const String & format_name,
    const std::optional<FormatSettings> & format_settings,
    IReadBufferIterator & read_buffer_iterator,
    const ContextPtr & context)
{
    return readSchemaFromFormatImpl(format_name, format_settings, read_buffer_iterator, context, /*structure_is_required=*/true).first;
}

std::pair<ColumnsDescription, String> detectFormatAndReadSchema(
    const std::optional<FormatSettings> & format_settings,
    IReadBufferIterator & read_buffer_iterator,
    const ContextPtr & context,
    bool structure_is_required)
{
    return readSchemaFromFormatImpl(std::nullopt, format_settings, read_buffer_iterator, context, structure_is_required);
}

SchemaCache::Key getKeyForSchemaCache(
    const String & source, const String & format, const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    return getKeysForSchemaCache({source}, format, format_settings, context).front();
}

static SchemaCache::Key makeSchemaCacheKey(const String & source, const String & format, const String & additional_format_info, const String & schema_inference_mode)
{
    return SchemaCache::Key{source, format, additional_format_info, schema_inference_mode};
}

SchemaCache::Keys getKeysForSchemaCache(
    const Strings & sources, const String & format, const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    /// For some formats data schema depends on some settings, so it's possible that
    /// two queries to the same source will get two different schemas. To process this
    /// case we add some additional information specific for the format to the cache key.
    /// For example, for Protobuf format additional information is the path to the schema
    /// and message name.
    String additional_format_info = FormatFactory::instance().getAdditionalInfoForSchemaCache(format, context, format_settings);
    String schema_inference_mode(magic_enum::enum_name(context->getSettingsRef()[Setting::schema_inference_mode].value));
    SchemaCache::Keys cache_keys;
    cache_keys.reserve(sources.size());
    std::transform(
        sources.begin(),
        sources.end(),
        std::back_inserter(cache_keys),
        [&](const auto & source) { return makeSchemaCacheKey(source, format, additional_format_info, schema_inference_mode); });
    return cache_keys;
}

std::optional<UInt128> getColumnNamesHashForNumRowsCache(
    const String & format, const std::optional<FormatSettings> & format_settings, const Block & header, const ContextPtr & context)
{
    if (!FormatFactory::instance().checkIfFormatNumRowsDependOnColumnNames(format, context, format_settings))
        return std::nullopt;

    std::optional<FormatSettings> settings_from_context;
    const FormatSettings & settings = format_settings ? *format_settings : settings_from_context.emplace(getFormatSettings(context));

    SipHash hash;
    hash.update(header.columns());
    /// Whether and how the names in the data are matched with the columns.
    hash.update(settings.with_names_use_header);
    hash.update(static_cast<UInt8>(settings.input_format_column_matching_case_sensitivity));

    /// The types are hashed as the format parses them (see `FormatFactory::getInput`).
    const auto header_to_parse = AggregateFunctionStatesFromValuesInputFormat::getHeaderToParse(header, settings.aggregate_function_input_format);
    for (const auto & column : header_to_parse ? *header_to_parse : header)
    {
        hash.update(column.name.size());
        hash.update(column.name);
        /// The canonical name spells out every parameter of the type, `IDataType::updateHash` does not (e.g. for `QBit`).
        const auto type_name = column.type->getName();
        hash.update(type_name.size());
        hash.update(type_name);
    }
    return hash.get128();
}

bool canUseNumRowsFromSchemaCache(const std::optional<FormatSettings> & format_settings, const ContextPtr & context)
{
    if (format_settings)
        return format_settings->input_allow_errors_num == 0 && format_settings->input_allow_errors_ratio == 0;

    const auto & settings = context->getSettingsRef();
    return settings[Setting::input_format_allow_errors_num] == 0 && settings[Setting::input_format_allow_errors_ratio] == 0;
}

}
