#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Formats/JSONUtils.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/EscapingRuleUtils.h>
#include <IO/LimitReadBuffer.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferValidUTF8.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/TypeTree.h>
#include <Common/ByteMatchMask.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/isValidUTF8.h>
#include <Common/typeid_cast.h>
#include <Columns/IColumn.h>
#include <Core/Block.h>

#include <base/find_symbols.h>
#include <base/scope_guard.h>

#include <Common/logger_useful.h>

#include <bit>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace JSONUtils
{
    template <const char opening_bracket, const char closing_bracket>
    static std::pair<bool, size_t>
    fileSegmentationEngineJSONEachRowImpl(ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t min_rows, size_t max_rows, size_t max_row_size)
    {
        skipWhitespaceIfAny(in);

        char * pos = in.position();
        /// Signed: a stray closing bracket in malformed input takes the depth below zero, and the
        /// `balance == 0` test below then behaves as it did when this wrapped.
        Int64 balance = 0;
        bool quotes = false;
        size_t number_of_rows = 0;
        bool need_more_data = true;
        size_t object_start_bytes = 0;

        if (max_rows && (max_rows < min_rows))
            max_rows = min_rows;

        while (loadAtPosition(in, memory, pos) && need_more_data)
        {
            /// Not restricted to the inside of an object: input that never opens a bracket must be bounded too,
            /// otherwise it is buffered until EOF.
            if (max_row_size)
            {
                const auto current_object_size = memory.size() + static_cast<size_t>(pos - in.position()) - object_start_bytes;
                if (current_object_size > max_row_size)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Size of JSON object at position {} is extremely large. Expected not greater than {} bytes, but current is {} bytes per object. "
                        "Increase the value of setting 'input_format_json_max_object_size' or check your data manually, "
                        "most likely JSON is malformed", in.count(), max_row_size, current_object_size);
            }

            if (quotes)
            {
                pos = find_first_symbols<'\\', '"'>(pos, in.buffer().end());

                if (pos > in.buffer().end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
                if (pos == in.buffer().end())
                    continue;

                if (*pos == '\\')
                {
                    ++pos;
                    if (loadAtPosition(in, memory, pos))
                        ++pos;
                }
                else if (*pos == '"')
                {
                    ++pos;
                    quotes = false;
                }
            }
            else
            {
                pos = find_first_symbols<opening_bracket, closing_bracket, '"'>(pos, in.buffer().end());

                if (pos > in.buffer().end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
                if (pos == in.buffer().end())
                    continue;

                if (*pos == opening_bracket)
                {
                    ++balance;
                    ++pos;
                }
                else if (*pos == closing_bracket)
                {
                    --balance;
                    ++pos;
                }
                else if (*pos == '"')
                {
                    quotes = true;
                    ++pos;
                }

                if (!quotes && balance == 0)
                {
                    object_start_bytes = memory.size() + static_cast<size_t>(pos - in.position());
                    ++number_of_rows;
                    if ((number_of_rows >= min_rows)
                        && ((memory.size() + static_cast<size_t>(pos - in.position()) >= min_bytes) || (number_of_rows == max_rows)))
                        need_more_data = false;
                }
            }
        }

        saveUpToPosition(in, memory, pos);
        return {loadAtPosition(in, memory, pos), number_of_rows};
    }

    std::pair<bool, size_t> fileSegmentationEngineJSONEachRow(
        ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t max_rows, size_t max_row_size)
    {
        return fileSegmentationEngineJSONEachRowImpl<'{', '}'>(in, memory, min_bytes, 1, max_rows, max_row_size);
    }

    std::pair<bool, size_t> fileSegmentationEngineJSONCompactEachRow(
        ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t min_rows, size_t max_rows, size_t max_row_size)
    {
        return fileSegmentationEngineJSONEachRowImpl<'[', ']'>(in, memory, min_bytes, min_rows, max_rows, max_row_size);
    }

    /// Requires `balance` > 0. Returns true if the row ends in these blocks, with `in` right after its end.
    template <const char opening_bracket, const char closing_bracket>
    static bool skipBlocksOfRow(ReadBuffer & in, bool & quotes, Int64 & balance)
    {
        char * pos = in.position();
        const char * const end = in.buffer().end();
        UInt64 starts_in_string = quotes ? ~UInt64{0} : 0;
        UInt64 prev_escaped = 0;

        for (; end - pos >= 64; pos += 64)
        {
            const UInt64 backslashes = byteMatchMask64(pos, '\\');
            const UInt64 quote_bytes = byteMatchMask64(pos, '"');
            const bool whole_block_in_string = starts_in_string && !(backslashes | quote_bytes);
            UInt64 openings = whole_block_in_string ? 0 : byteMatchMask64(pos, opening_bracket);
            UInt64 closings = whole_block_in_string ? 0 : byteMatchMask64(pos, closing_bracket);

            if (!(backslashes | quote_bytes | openings | closings))
            {
                /// `find_first_symbols` in the caller passes a long run without special symbols faster.
                pos += 64;
                prev_escaped = 0;
                break;
            }

            const UInt64 escaped = escapedBytesMask(backslashes, prev_escaped);
            const UInt64 in_string = prefixXor(quote_bytes & ~escaped) ^ starts_in_string;
            openings &= ~(in_string | escaped);
            closings &= ~(in_string | escaped);

            if (balance > std::popcount(closings))
            {
                balance += std::popcount(openings) - std::popcount(closings);
            }
            else
            {
                for (UInt64 brackets = openings | closings; brackets; brackets &= brackets - 1)
                {
                    const int i = std::countr_zero(brackets);
                    balance += ((openings >> i) & 1) ? 1 : -1;
                    if (balance == 0)
                    {
                        in.position() = pos + i + 1;
                        quotes = false;
                        return true;
                    }
                }
            }

            starts_in_string = static_cast<UInt64>(static_cast<Int64>(in_string) >> 63);
        }

        /// A trailing backslash is left to the caller: the byte it escapes can be in the next buffer.
        in.position() = pos - prev_escaped;
        quotes = starts_in_string != 0;
        return false;
    }

    template <const char opening_bracket, const char closing_bracket>
    bool trySkipRowForJSONEachRowImpl(ReadBuffer & in)
    {
        static constexpr size_t min_row_bytes_for_blocks = 16;

        /// Signed: a stray closing bracket in malformed input takes the depth below zero, and the
        /// `balance == 0` test below then behaves as it did when this wrapped.
        Int64 balance = 0;
        bool quotes = false;
        const size_t row_start = in.count();

        if (!in.eof() && *in.position() == opening_bracket)
        {
            ++in.position();
            balance = 1;
        }

        while (!in.eof())
        {
            if (quotes && balance > 0 && in.count() - row_start >= min_row_bytes_for_blocks
                && skipBlocksOfRow<opening_bracket, closing_bracket>(in, quotes, balance))
                return;

            if (quotes)
            {
                auto * pos = find_first_symbols<'\\', '"'>(in.position(), in.buffer().end());
                in.position() = pos;

                if (in.position() > in.buffer().end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
                if (in.position() == in.buffer().end())
                    continue;

                if (*in.position() == '\\')
                {
                    ++in.position();
                    if (!in.eof())
                        ++in.position();
                }
                else if (*in.position() == '"')
                {
                    ++in.position();
                    quotes = false;
                }
            }
            else
            {
                auto * pos = find_first_symbols<opening_bracket, closing_bracket, '\\', '"'>(in.position(), in.buffer().end());
                in.position() = pos;

                if (in.position() > in.buffer().end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
                if (in.position() == in.buffer().end())
                    continue;

                if (*in.position() == opening_bracket)
                {
                    ++balance;
                    ++in.position();
                }
                else if (*in.position() == closing_bracket)
                {
                    --balance;
                    ++in.position();
                }
                else if (*in.position() == '\\')
                {
                    ++in.position();
                    if (!in.eof())
                        ++in.position();
                }
                else if (*in.position() == '"')
                {
                    quotes = true;
                    ++in.position();
                }

                if (balance == 0)
                    return true;
            }
        }

        return false;
    }

    bool trySkipRowForJSONEachRow(ReadBuffer & in)
    {
        return trySkipRowForJSONEachRowImpl<'{', '}'>(in);
    }

    void skipRowForJSONEachRow(ReadBuffer & in)
    {
        if (!trySkipRowForJSONEachRow(in))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected eof");
    }

    void skipRowForJSONCompactEachRow(ReadBuffer & in)
    {
        if (!trySkipRowForJSONEachRowImpl<'[', ']'>(in))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected eof");
    }

    NamesAndTypesList readRowAndGetNamesAndDataTypesForJSONEachRow(
        ReadBuffer & in, const FormatSettings & settings, JSONInferenceInfo * inference_info, const String & name_read_before)
    {
        skipWhitespaceIfAny(in);
        assertChar('{', in);
        skipWhitespaceIfAny(in);
        bool first = true;
        NamesAndTypesList names_and_types;
        NameSet row_field_names;
        const String name_read_before_key
            = settings.skip_duplicated_fields ? getColumnMatchingKeyForSchemaInference(name_read_before, settings) : String{};
        const size_t row_start_bytes = in.count();
        while (!in.eof() && *in.position() != '}')
        {
            if (!first)
                assertChar(',', in);
            else
                first = false;

            auto name = readFieldName(in, settings.json);
            const String key = settings.skip_duplicated_fields ? getColumnMatchingKeyForSchemaInference(name, settings) : String{};
            if (settings.skip_duplicated_fields && !row_field_names.insert(key).second)
            {
                skipJSONField(in, name, settings.json);
            }
            else if (settings.skip_duplicated_fields && !name_read_before.empty() && key == name_read_before_key)
            {
                skipJSONField(in, name, settings.json);
                names_and_types.emplace_back(name, nullptr);
            }
            else
            {
                names_and_types.emplace_back(name, tryInferDataTypeForSingleJSONField(in, settings, inference_info));
            }
            skipWhitespaceIfAny(in);

            if (settings.json.max_row_size_for_json_each_row
                && in.count() - row_start_bytes > settings.json.max_row_size_for_json_each_row)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Size of JSON object at position {} is extremely large. "
                    "Expected not greater than {} bytes, but current is {} bytes per object. "
                    "Increase the value of setting 'input_format_json_max_object_size' "
                    "or check your data manually, most likely JSON is malformed",
                    in.count(),
                    settings.json.max_row_size_for_json_each_row,
                    in.count() - row_start_bytes);
        }

        if (in.eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while reading JSON object");

        assertChar('}', in);
        return names_and_types;
    }

    DataTypes readRowAndGetDataTypesForJSONCompactEachRow(ReadBuffer & in, const FormatSettings & settings, JSONInferenceInfo * inference_info)
    {
        skipWhitespaceIfAny(in);
        assertChar('[', in);
        skipWhitespaceIfAny(in);
        bool first = true;
        DataTypes types;
        const size_t row_start_bytes = in.count();
        while (!in.eof() && *in.position() != ']')
        {
            if (!first)
                assertChar(',', in);
            else
                first = false;
            auto type = tryInferDataTypeForSingleJSONField(in, settings, inference_info);
            types.push_back(std::move(type));
            skipWhitespaceIfAny(in);

            if (settings.json.max_row_size_for_json_each_row
                && in.count() - row_start_bytes > settings.json.max_row_size_for_json_each_row)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Size of JSON object at position {} is extremely large. "
                    "Expected not greater than {} bytes, but current is {} bytes per object. "
                    "Increase the value of setting 'input_format_json_max_object_size' "
                    "or check your data manually, most likely JSON is malformed",
                    in.count(),
                    settings.json.max_row_size_for_json_each_row,
                    in.count() - row_start_bytes);
        }

        if (in.eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while reading JSON array");

        assertChar(']', in);
        return types;
    }

    bool canParallelParseJSONEachRow(PeekableReadBuffer & buf, const FormatSettings &, size_t min_chunk_bytes)
    {
        /// The checkpoint retains all skipped whitespace until the factory rewinds the input.
        LimitReadBuffer prefix(buf, {.read_no_more = min_chunk_bytes});
        skipWhitespaceIfAny(prefix);
        return !prefix.eof() && *prefix.position() != '[';
    }

    template <typename ReturnType, bool default_column_return_value, typename NestedDeserializeFunc>
    ReturnType deserializeEmpyStringAsDefaultOrNestedImpl(IColumn & column, ReadBuffer & istr, NestedDeserializeFunc && deserialize_nested, const IDataType * type)
    {
        static constexpr auto throw_exception = std::is_same_v<ReturnType, void>;

        static constexpr auto EMPTY_STRING = "\"\"";
        static constexpr auto EMPTY_STRING_LENGTH = std::string_view(EMPTY_STRING).length();

        if (istr.eof() || *istr.position() != EMPTY_STRING[0])
            return deserialize_nested(column, istr);

        auto do_deserialize = [type](IColumn & column_, ReadBuffer & buf, auto && check_for_empty_string, auto && deserialize) -> ReturnType
        {
            if (check_for_empty_string(buf))
            {
                if (type && !type->isDefaultInsertTrivial())
                    type->insertDefaultInto(column_);
                else
                    column_.insertDefault();
                return ReturnType(default_column_return_value);
            }
            return deserialize(column_, buf);
        };

        if (istr.available() >= EMPTY_STRING_LENGTH)
        {
            /// We have enough data in buffer to check if we have an empty string.
            auto check_for_empty_string = [](ReadBuffer & buf) -> bool
            {
                auto * pos = buf.position();
                if (checkString(EMPTY_STRING, buf))
                    return true;
                buf.position() = pos;
                return false;
            };

            return do_deserialize(column, istr, check_for_empty_string, deserialize_nested);
        }

        /// We don't have enough data in buffer to check if we have an empty string.
        /// Use PeekableReadBuffer to make a checkpoint before checking for an
        /// empty string and rollback if check was failed.

        auto check_for_empty_string = [](ReadBuffer & buf) -> bool
        {
            auto & peekable_buf = assert_cast<PeekableReadBuffer &>(buf);
            peekable_buf.setCheckpoint();
            SCOPE_EXIT(peekable_buf.dropCheckpoint());
            if (checkString(EMPTY_STRING, peekable_buf))
                return true;
            peekable_buf.rollbackToCheckpoint();
            return false;
        };

        auto deserialize_nested_with_check = [&deserialize_nested](IColumn & column_, ReadBuffer & buf) -> ReturnType
        {
            auto & peekable_buf = assert_cast<PeekableReadBuffer &>(buf);
            if constexpr (throw_exception)
                deserialize_nested(column_, peekable_buf);
            else if (!deserialize_nested(column_, peekable_buf))
                return ReturnType(false);

            if (unlikely(peekable_buf.hasUnreadData()))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect state while parsing JSON: PeekableReadBuffer has unread data in own memory: {}", String(peekable_buf.position(), peekable_buf.available()));

            return ReturnType(true);
        };

        PeekableReadBuffer peekable_buf(istr);
        return do_deserialize(column, peekable_buf, check_for_empty_string, deserialize_nested_with_check);
    }

    static bool tryInsertText(IColumn & column, const DataTypePtr & type, const String & text)
    {
        auto nested_type = removeNullable(type);

        if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(nested_type.get()))
        {
            Int8 value = 0;
            return enum8->tryGetValue(value, text) && column.tryInsert(value);
        }

        if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(nested_type.get()))
        {
            Int16 value = 0;
            return enum16->tryGetValue(value, text) && column.tryInsert(value);
        }

        return column.tryInsert(text);
    }

    bool readField(
        ReadBuffer & in,
        IColumn & column,
        const DataTypePtr & type,
        const SerializationPtr & serialization,
        const String & column_name,
        const FormatSettings & format_settings,
        bool yield_strings)
    {
        try
        {
            if (yield_strings)
            {
                /// Dynamic has no null marker in whole text.
                const bool as_nullable = format_settings.null_as_default && !isNullableOrLowCardinalityNullable(type) && !isVariant(type);
                String str;
                readJSONString(str, in, format_settings.json);

                if (format_settings.json.empty_as_default && str.empty())
                {
                    if (type->isDefaultInsertTrivial())
                        column.insertDefault();
                    else
                        type->insertDefaultInto(column);
                    return false;
                }

                /// The output formats write NULL as 'ᴺᵁᴸᴸ', so 'null' is a value in a column that can hold this text.
                if (equalsCaseInsensitive(str, "null") && tryInsertText(column, type, str))
                    return true;

                ReadBufferFromString buf(str);

                if (as_nullable)
                    return SerializationNullable::deserializeNullAsDefaultOrNestedWholeText(column, buf, format_settings, serialization, type.get());

                serialization->deserializeWholeText(column, buf, format_settings);
                return true;
            }

            const bool as_nullable = format_settings.null_as_default && !canContainNull(*type);
            auto deserialize = [as_nullable, &format_settings, &serialization, &type](IColumn & column_, ReadBuffer & buf) -> bool
            {
                if (as_nullable)
                    return SerializationNullable::deserializeNullAsDefaultOrNestedTextJSON(column_, buf, format_settings, serialization, type.get());

                serialization->deserializeTextJSON(column_, buf, format_settings);
                return true;
            };

            if (format_settings.json.empty_as_default)
                return deserializeEmpyStringAsDefaultOrNestedImpl<bool, false>(column, in, deserialize, type.get());
            return deserialize(column, in);
        }
        catch (Exception & e)
        {
            e.addMessage("(while reading the value of key " + column_name + ")");
            throw;
        }
    }

    void writeFieldDelimiter(WriteBuffer & out, size_t new_lines)
    {
        writeChar(',', out);
        writeChar('\n', new_lines, out);
    }

    void writeFieldCompactDelimiter(WriteBuffer & out) { writeCString(", ", out); }

    static void writeTitle(std::string_view title, WriteBuffer & out, size_t indent, std::string_view after_delimiter)
    {
        writeChar('\t', indent, out);
        writeChar('"', out);
        out.write(title.data(), title.size());
        out.write("\":", 2);
        if (!after_delimiter.empty())
            out.write(after_delimiter.data(), after_delimiter.size());
    }

    static void writeTitlePretty(std::string_view title, WriteBuffer & out, const FormatSettings & settings, size_t indent, std::string_view after_delimiter)
    {
        writeChar(settings.json.pretty_print_indent, indent * settings.json.pretty_print_indent_multiplier, out);
        writeChar('"', out);
        out.write(title.data(), title.size());
        out.write("\":", 2);
        if (!after_delimiter.empty())
            out.write(after_delimiter.data(), after_delimiter.size());
    }

    void writeObjectStart(WriteBuffer & out, size_t indent, const char * title)
    {
        if (title)
            writeTitle(title, out, indent, "\n");
        writeChar('\t', indent, out);
        writeCString("{\n", out);
    }

    void writeCompactObjectStart(WriteBuffer & out, size_t indent, const char * title)
    {
        if (title)
            writeTitle(title, out, indent, " ");
        writeCString("{", out);
    }

    void writeCompactObjectEnd(WriteBuffer & out)
    {
        writeChar('}', out);
    }

    void writeObjectEnd(WriteBuffer & out, size_t indent)
    {
        writeChar('\n', out);
        writeChar('\t', indent, out);
        writeChar('}', out);
    }

    void writeArrayStart(WriteBuffer & out, size_t indent, const char * title)
    {
        if (title)
            writeTitle(title, out, indent, "\n");
        writeChar('\t', indent, out);
        writeCString("[\n", out);
    }

    void writeCompactArrayStart(WriteBuffer & out, size_t indent, const char * title)
    {
        if (title)
            writeTitle(title, out, indent, " ");
        else
            writeChar('\t', indent, out);
        writeCString("[", out);
    }

    void writeArrayEnd(WriteBuffer & out, size_t indent)
    {
        writeChar('\n', out);
        writeChar('\t', indent, out);
        writeChar(']', out);
    }

    void writeCompactArrayEnd(WriteBuffer & out) { writeChar(']', out); }

    void writeFieldFromColumn(
        const IColumn & column,
        const ISerialization & serialization,
        size_t row_num,
        bool yield_strings,
        const FormatSettings & settings,
        WriteBuffer & out,
        std::optional<std::string_view> name,
        size_t indent,
        std::string_view title_after_delimiter,
        bool pretty_json)
    {
        if (name.has_value())
        {
            if (pretty_json)
            {
                writeTitlePretty(*name, out, settings, indent, title_after_delimiter);
            }
            else
            {
                writeTitle(*name, out, indent, title_after_delimiter);
            }
        }

        if (yield_strings)
        {
            if (column.isNullAt(row_num))
            {
                writeJSONString("ᴺᵁᴸᴸ", out, settings);
                return;
            }

            WriteBufferFromOwnString buf;

            serialization.serializeText(column, row_num, buf, settings);
            writeJSONString(buf.str(), out, settings);
        }
        else
        {
            if (pretty_json)
            {
                serialization.serializeTextJSONPretty(column, row_num, out, settings, indent);
            }
            else
            {
                serialization.serializeTextJSON(column, row_num, out, settings);
            }
        }
    }

    void writeColumns(
        const Columns & columns,
        const Names & names,
        const Serializations & serializations,
        size_t row_num,
        bool yield_strings,
        const FormatSettings & settings,
        WriteBuffer & out,
        size_t indent)
    {
        for (size_t i = 0; i < columns.size(); ++i)
        {
            if (i != 0)
                writeFieldDelimiter(out);
            writeFieldFromColumn(*columns[i], *serializations[i], row_num, yield_strings, settings, out, names[i], indent);
        }
    }

    void writeCompactColumns(
        const Columns & columns,
        const Serializations & serializations,
        size_t row_num,
        bool yield_strings,
        const FormatSettings & settings,
        WriteBuffer & out)
    {
        for (size_t i = 0; i < columns.size(); ++i)
        {
            if (i != 0)
                writeFieldCompactDelimiter(out);
            writeFieldFromColumn(*columns[i], *serializations[i], row_num, yield_strings, settings, out);
        }
    }

    void writeMetadata(const Names & names, const DataTypes & types, const FormatSettings & settings, WriteBuffer & out)
    {
        writeArrayStart(out, 1, "meta");

        for (size_t i = 0; i < names.size(); ++i)
        {
            writeObjectStart(out, 2);

            writeTitle("name", out, 3, " ");

            /// The field names are pre-escaped to be put into JSON string literal.
            writeChar('"', out);
            writeString(names[i], out);
            writeChar('"', out);

            writeFieldDelimiter(out);
            writeTitle("type", out, 3, " ");
            writeJSONString(types[i]->getName(), out, settings);
            writeObjectEnd(out, 2);

            if (i + 1 < names.size())
                writeFieldDelimiter(out);
        }

        writeArrayEnd(out, 1);
    }

    void writeAdditionalInfo(
        size_t rows,
        size_t rows_before_limit,
        bool applied_limit,
        size_t rows_before_aggregation,
        bool applied_aggregation,
        const Stopwatch & watch,
        const Progress & progress,
        bool write_statistics,
        WriteBuffer & out)
    {
        writeFieldDelimiter(out, 2);
        writeTitle("rows", out, 1, " ");
        writeIntText(rows, out);

        if (applied_limit)
        {
            writeFieldDelimiter(out, 2);
            writeTitle("rows_before_limit_at_least", out, 1, " ");
            writeIntText(rows_before_limit, out);
        }
        if (applied_aggregation)
        {
            writeFieldDelimiter(out, 2);
            writeTitle("rows_before_aggregation", out, 1, " ");
            writeIntText(rows_before_aggregation, out);
        }
        if (write_statistics)
        {
            writeFieldDelimiter(out, 2);
            writeObjectStart(out, 1, "statistics");

            writeTitle("elapsed", out, 2, " ");
            writeText(watch.elapsedSeconds(), out);
            writeFieldDelimiter(out);

            writeTitle("rows_read", out, 2, " ");
            writeText(progress.read_rows.load(), out);
            writeFieldDelimiter(out);

            writeTitle("bytes_read", out, 2, " ");
            writeText(progress.read_bytes.load(), out);

            writeObjectEnd(out, 1);
        }
    }

    void writeException(const String & exception_message, WriteBuffer & out, const FormatSettings & settings, size_t indent)
    {
        writeTitle("exception", out, indent, " ");
        writeJSONString(exception_message, out, settings);
    }

    Strings makeNamesValidJSONStrings(std::span<const String> names, const FormatSettings & settings, bool validate_utf8)
    {
        Strings result;
        result.reserve(names.size());
        for (const auto & name : names)
        {
            WriteBufferFromOwnString buf;
            if (validate_utf8)
            {
                WriteBufferValidUTF8 validating_buf(buf);
                writeJSONString(name, validating_buf, settings);
                /// The destructor of `WriteBufferValidUTF8` catches and suppresses a failure of the
                /// final flush, which would leave `buf` empty (or partial) and make the `substr`
                /// below throw `std::out_of_range` - an exception in a release build instead of the
                /// real error. Flush explicitly so a failure propagates as itself.
                validating_buf.finalize();
            }
            else
                writeJSONString(name, buf, settings);

            result.push_back(buf.str().substr(1, buf.str().size() - 2));
        }
        return result;
    }

    bool namesMayProduceRawBytesInJSON(const Strings & names, const FormatSettings & settings, bool validate_utf8)
    {
        /// When validation is on, `makeNamesValidJSONStrings` runs the names through
        /// `WriteBufferValidUTF8`, which replaces invalid sequences, so the result is always valid.
        if (validate_utf8)
            return false;

        for (const auto & escaped : makeNamesValidJSONStrings(names, settings, validate_utf8))
            if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(escaped.data()), escaped.size()))
                return true;

        return false;
    }

    bool metadataTypeNamesMayProduceRawBytesInJSON(const Block & header, const FormatSettings & settings)
    {
        /// When any value type may itself emit invalid UTF-8, the adaptor installs a
        /// `WriteBufferValidUTF8` around the whole output, which also validates the `meta.type`
        /// strings, so the type names cannot leak raw bytes.
        for (const auto & type : header.getDataTypes())
            if (!type->textCanContainOnlyValidUTF8())
                return false;

        /// Otherwise the validating buffer is skipped and the type names are written verbatim,
        /// mirroring `namesMayProduceRawBytesInJSON` with validation off.
        return namesMayProduceRawBytesInJSON(header.getDataTypeNames(), settings, /*validate_utf8=*/false);
    }

    bool tupleElementNamesMayProduceRawBytesInJSON(const Block & header, const FormatSettings & settings, bool validate_utf8)
    {
        if (!settings.json.write_named_tuples_as_objects)
            return false;

        /// When validation is on and some value type may itself emit invalid UTF-8, the format
        /// installs `WriteBufferValidUTF8` over the whole output, which also sanitizes the keys
        /// synthesized from the element names. Note that this cannot be short-circuited on
        /// `validate_utf8` alone: `DataTypeTuple::textCanContainOnlyValidUTF8` ignores the element
        /// names, so a `Tuple` of clean value types with a non-UTF-8 element name does not install
        /// the buffer even with validation on.
        if (validate_utf8)
        {
            for (const auto & type : header.getDataTypes())
                if (!type->textCanContainOnlyValidUTF8())
                    return false;
        }

        Strings names;
        auto collect = [&](const IDataType & type)
        {
            if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type); tuple && tuple->hasExplicitNames())
                for (const auto & name : tuple->getElementNames())
                    names.push_back(name);
        };
        for (const auto & type : header.getDataTypes())
            forEachInTypeTree(*type, collect);

        if (names.empty())
            return false;

        return namesMayProduceRawBytesInJSON(names, settings, /*validate_utf8=*/false);
    }

    bool boolRepresentationsMayProduceRawBytesInJSONStrings(const Block & header, const FormatSettings & settings, bool validate_utf8)
    {
        if (!settingsLiteralsMayProduceRawBytes(settings, FormatSettings::EscapingRule::None))
            return false;

        /// When validation is on and some value type may itself emit invalid UTF-8, the format
        /// installs `WriteBufferValidUTF8` over the whole output, which also sanitizes the `Bool`
        /// representations. This cannot be short-circuited on `validate_utf8` alone: the `Bool`
        /// value type is itself "clean" (`textCanContainOnlyValidUTF8`), so a header of clean value
        /// types with a non-UTF-8 representation does not install the buffer even with validation on.
        if (validate_utf8)
        {
            for (const auto & type : header.getDataTypes())
                if (!type->textCanContainOnlyValidUTF8())
                    return false;
        }

        return true;
    }

    void skipColon(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar(':', in);
        skipWhitespaceIfAny(in);
    }

    static bool checkAndSkipColon(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar(':', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    String readFieldName(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        skipWhitespaceIfAny(in);
        String field;
        readJSONString(field, in, settings);
        skipColon(in);
        return field;
    }

    static bool tryReadFieldName(ReadBuffer & in, String & field, const FormatSettings::JSON & settings)
    {
        skipWhitespaceIfAny(in);
        return tryReadJSONStringInto(field, in, settings) && checkAndSkipColon(in);
    }

    static String readStringField(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        skipWhitespaceIfAny(in);
        String value;
        readJSONString(value, in, settings);
        skipWhitespaceIfAny(in);
        return value;
    }

    static bool tryReadStringField(ReadBuffer & in, String & value, const FormatSettings::JSON & settings)
    {
        skipWhitespaceIfAny(in);
        if (!tryReadJSONStringInto(value, in, settings))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    void skipArrayStart(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar('[', in);
        skipWhitespaceIfAny(in);
    }

    bool checkAndSkipArrayStart(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar('[', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    void skipArrayEnd(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar(']', in);
        skipWhitespaceIfAny(in);
    }

    bool checkAndSkipArrayEnd(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar(']', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    void skipObjectStart(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar('{', in);
        skipWhitespaceIfAny(in);
    }

    void skipObjectEnd(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar('}', in);
        skipWhitespaceIfAny(in);
    }

    bool checkAndSkipObjectStart(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar('{', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    bool checkAndSkipObjectEnd(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar('}', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    void skipComma(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        assertChar(',', in);
        skipWhitespaceIfAny(in);
    }

    bool checkAndSkipComma(ReadBuffer & in)
    {
        skipWhitespaceIfAny(in);
        if (!checkChar(',', in))
            return false;
        skipWhitespaceIfAny(in);
        return true;
    }

    static std::pair<String, String> readStringFieldNameAndValue(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        auto field_name = readFieldName(in, settings);
        auto field_value = readStringField(in, settings);
        return {field_name, field_value};
    }

    static bool tryReadStringFieldNameAndValue(ReadBuffer & in, std::pair<String, String> & field_and_value, const FormatSettings::JSON & settings)
    {
        return tryReadFieldName(in, field_and_value.first, settings) && tryReadStringField(in, field_and_value.second, settings);
    }

    static NameAndTypePair readObjectWithNameAndType(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        skipObjectStart(in);
        auto [first_field_name, first_field_value] = readStringFieldNameAndValue(in, settings);
        skipComma(in);
        auto [second_field_name, second_field_value] = readStringFieldNameAndValue(in, settings);

        NameAndTypePair name_and_type;
        if (first_field_name == "name" && second_field_name == "type")
            name_and_type = {first_field_value, getStoredDataType(second_field_value)};
        else if (second_field_name == "name" && first_field_name == "type")
            name_and_type = {second_field_value, getStoredDataType(first_field_value)};
        else
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                R"(Expected two fields "name" and "type" with column name and type, found fields "{}" and "{}")",
                first_field_name,
                second_field_name);
        skipObjectEnd(in);
        return name_and_type;
    }

    static bool tryReadObjectWithNameAndType(ReadBuffer & in, NameAndTypePair & name_and_type, const FormatSettings::JSON & settings)
    {
        if (!checkAndSkipObjectStart(in))
            return false;

        std::pair<String, String> first_field_and_value;
        if (!tryReadStringFieldNameAndValue(in, first_field_and_value, settings))
            return false;

        if (!checkAndSkipComma(in))
            return false;

        std::pair<String, String> second_field_and_value;
        if (!tryReadStringFieldNameAndValue(in, second_field_and_value, settings))
            return false;

        if (first_field_and_value.first == "name" && second_field_and_value.first == "type")
        {
            auto type = tryGetStoredDataType(second_field_and_value.second);
            if (!type)
                return false;
            name_and_type = {first_field_and_value.second, type};
        }
        else if (second_field_and_value.first == "name" && first_field_and_value.first == "type")
        {
            auto type = tryGetStoredDataType(first_field_and_value.second);
            if (!type)
                return false;
            name_and_type = {second_field_and_value.second, type};
        }
        else
        {
            return false;
        }

        return checkAndSkipObjectEnd(in);
    }

    NamesAndTypesList readMetadata(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        auto field_name = readFieldName(in, settings);
        if (field_name != "meta")
            throw Exception(ErrorCodes::INCORRECT_DATA, "Expected field \"meta\" with columns names and types, found field {}", field_name);
        skipArrayStart(in);
        NamesAndTypesList names_and_types;
        bool first = true;
        while (!checkAndSkipArrayEnd(in))
        {
            if (!first)
                skipComma(in);
            else
                first = false;

            names_and_types.push_back(readObjectWithNameAndType(in, settings));
        }
        return names_and_types;
    }

    bool tryReadMetadata(ReadBuffer & in, NamesAndTypesList & names_and_types, const FormatSettings::JSON & settings)
    {
        String field_name;
        if (!tryReadFieldName(in, field_name, settings) || field_name != "meta")
            return false;

        if (!checkAndSkipArrayStart(in))
            return false;

        bool first = true;
        while (!checkAndSkipArrayEnd(in))
        {
            if (!first)
            {
                if (!checkAndSkipComma(in))
                    return false;
            }
            else
            {
                first = false;
            }

            NameAndTypePair name_and_type;
            if (!tryReadObjectWithNameAndType(in, name_and_type, settings))
                return false;
            names_and_types.push_back(name_and_type);
        }

        return !names_and_types.empty();
    }

    void validateMetadataByHeader(const NamesAndTypesList & names_and_types_from_metadata, const Block & header)
    {
        for (const auto & [name, type] : names_and_types_from_metadata)
        {
            if (!header.has(name))
                continue;

            auto header_type = header.getByName(name).type;
            if (!type->equals(*header_type))
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Type {} of column '{}' from metadata is not the same as type in header {}",
                    type->getName(), name, header_type->getName());
        }
    }

    NamesAndTypesList readMetadataAndValidateHeader(ReadBuffer & in, const Block & header, const FormatSettings::JSON & settings)
    {
        auto names_and_types = JSONUtils::readMetadata(in, settings);
        validateMetadataByHeader(names_and_types, header);
        return names_and_types;
    }

    bool skipUntilFieldInObject(ReadBuffer & in, const String & desired_field_name, const FormatSettings::JSON & settings)
    {
        while (!checkAndSkipObjectEnd(in))
        {
            auto field_name = JSONUtils::readFieldName(in, settings);
            if (field_name == desired_field_name)
                return true;
        }

        return false;
    }

    void skipTheRestOfObject(ReadBuffer & in, const FormatSettings::JSON & settings)
    {
        while (!checkAndSkipObjectEnd(in))
        {
            skipComma(in);
            auto name = readFieldName(in, settings);
            skipWhitespaceIfAny(in);
            skipJSONField(in, name, settings);
        }
    }

    template <typename ReturnType, bool default_column_return_value>
    ReturnType deserializeEmpyStringAsDefaultOrNested(IColumn & column, ReadBuffer & istr, NestedDeserialize<ReturnType> deserialize_nested, const IDataType * type)
    {
        return deserializeEmpyStringAsDefaultOrNestedImpl<ReturnType, default_column_return_value>(column, istr, deserialize_nested, type);
    }

    template void deserializeEmpyStringAsDefaultOrNested<void, true>(IColumn & column, ReadBuffer & istr, NestedDeserialize<void> deserialize_nested, const IDataType * type);
    template bool deserializeEmpyStringAsDefaultOrNested<bool, true>(IColumn & column, ReadBuffer & istr, NestedDeserialize<bool> deserialize_nested, const IDataType * type);
}

}
