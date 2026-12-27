#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/Operators.h>

#include <Columns/IColumn.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Formats/verbosePrintString.h>
#include <Formats/registerWithNamesAndTypes.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/EscapingRuleUtils.h>
#include <Processors/Formats/DelimitedTextBatchReader.h>
#include <Processors/Formats/Impl/CSVRowInputFormat.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>


namespace ProfileEvents
{
    extern const Event TextFormatRowsSkippedInBatches;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{
    void checkBadDelimiter(char delimiter, bool allow_whitespace_or_tab_as_delimiter)
    {
        if ((delimiter == ' ' || delimiter == '\t') && allow_whitespace_or_tab_as_delimiter)
        {
            return;
        }
        constexpr std::string_view bad_delimiters = " \t\"'.UL";
        if (bad_delimiters.contains(delimiter))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "CSV format may not work correctly with delimiter '{}'. Try use CustomSeparated format instead",
                delimiter);
    }
}

CSVRowInputFormat::CSVRowInputFormat(
    SharedHeader header_,
    ReadBuffer & in_,
    const Params & params_,
    bool with_names_,
    bool with_types_,
    const FormatSettings & format_settings_)
    : CSVRowInputFormat(
        std::move(header_), std::make_shared<PeekableReadBuffer>(in_), params_, with_names_, with_types_, format_settings_)
{
}

CSVRowInputFormat::CSVRowInputFormat(
    SharedHeader header_,
    std::shared_ptr<PeekableReadBuffer> in_,
    const Params & params_,
    bool with_names_,
    bool with_types_,
    const FormatSettings & format_settings_,
    std::unique_ptr<CSVFormatReader> format_reader_)
    : RowInputFormatWithNamesAndTypes(
        std::move(header_),
        *in_,
        params_,
        false,
        with_names_,
        with_types_,
        format_settings_,
        std::move(format_reader_),
        format_settings_.csv.try_detect_header,
        format_settings_.csv.allow_variable_number_of_columns),
    buf(std::move(in_))
{
    checkBadDelimiter(format_settings_.csv.delimiter, format_settings_.csv.allow_whitespace_or_tab_as_delimiter);
}

CSVRowInputFormat::CSVRowInputFormat(
    SharedHeader header_,
    std::shared_ptr<PeekableReadBuffer> in_,
    const Params & params_,
    bool with_names_,
    bool with_types_,
    const FormatSettings & format_settings_)
    : RowInputFormatWithNamesAndTypes(
        std::move(header_),
        *in_,
        params_,
        false,
        with_names_,
        with_types_,
        format_settings_,
        std::make_unique<CSVFormatReader>(*in_, format_settings_),
        format_settings_.csv.try_detect_header,
        format_settings_.csv.allow_variable_number_of_columns),
    buf(std::move(in_))
{
    checkBadDelimiter(format_settings_.csv.delimiter, format_settings_.csv.allow_whitespace_or_tab_as_delimiter);
}

void CSVRowInputFormat::syncAfterError()
{
    skipToNextLineOrEOF(*buf);
}

void CSVRowInputFormat::setReadBuffer(ReadBuffer & in_)
{
    buf = std::make_unique<PeekableReadBuffer>(wrapReadBufferForBOMIfNeeded(in_));
    RowInputFormatWithNamesAndTypes::setReadBufferWithoutBOMWrapping(*buf);
}

void CSVRowInputFormat::resetReadBuffer()
{
    buf.reset();
    RowInputFormatWithNamesAndTypes::resetReadBuffer();
}

namespace
{

/// Whether a `"` (or `'`) seen now may open a quoted field. The row scanners do not know the column type, while the
/// real parser does: e.g. for String a `\v`, `\f`, `\r` or an initial BOM before a quote is field data, for Array or
/// Tuple it is skipped. So the state is three-valued:
///  - Yes:   the quote is at a field start for every type (right after a delimiter, row start, or whitespace that is skipped for every type);
///  - No:    some content byte precedes the quote in this field, so it is a literal for every type;
///  - Maybe: only bytes that some types skip precede the quote. The previous behaviour is kept here (a `"` opens a quote, a `'` does not).
enum class QuoteStart
{
    No,
    Maybe,
    Yes,
};

QuoteStart detectInitialBomQuoteStart(ReadBuffer & istr)
{
    if (istr.count() != 0)
        return QuoteStart::Yes;

    static constexpr unsigned char bom_bytes[3] = {0xEF, 0xBB, 0xBF};
    size_t seen = 0;
    while (seen < 3 && !istr.eof() && static_cast<unsigned char>(*istr.position()) == bom_bytes[seen])
    {
        ++istr.position();
        ++seen;
    }

    if (seen == 3)
        return QuoteStart::Maybe;
    if (seen > 0)
        return QuoteStart::No;
    return QuoteStart::Yes;
}

QuoteStart detectInitialBomQuoteStart(ReadBuffer & in, DB::Memory<> & memory, char *& pos, bool bom_is_skipped)
{
    if (in.count() != 0)
        return QuoteStart::Yes;

    static constexpr unsigned char bom_bytes[3] = {0xEF, 0xBB, 0xBF};
    size_t seen = 0;
    while (seen < 3 && loadAtPosition(in, memory, pos) && static_cast<unsigned char>(*pos) == bom_bytes[seen])
    {
        ++pos;
        ++seen;
    }

    if (seen == 3)
        return bom_is_skipped ? QuoteStart::Yes : QuoteStart::Maybe;
    if (seen > 0)
        return QuoteStart::No;
    return QuoteStart::Yes;
}

[[gnu::noinline]] QuoteStart updateQuoteStart(
    const char * span_start, const char * pos, QuoteStart state,
    char delimiter, char tuple_delimiter, bool whitespace_is_skipped)
{
    bool seen_ambiguous = false;
    for (const char * p = pos; p > span_start; --p)
    {
        char c = *(p - 1);
        if (c == delimiter)
            return seen_ambiguous ? QuoteStart::Maybe : QuoteStart::Yes;
        /// A tuple delimiter that differs from the field delimiter (e.g. HiveText) is ordinary field content
        /// for non-tuple columns, and the scanners do not know the column type, so it is only an ambiguous start.
        if (c == tuple_delimiter)
            return QuoteStart::Maybe;
        if (c == ' ' || c == '\t')
        {
            if (!whitespace_is_skipped)
                seen_ambiguous = true;
            continue;
        }
        if (c == '\v' || c == '\f')
        {
            seen_ambiguous = true;
            continue;
        }
        return QuoteStart::No;
    }
    if (seen_ambiguous)
        return state == QuoteStart::No ? QuoteStart::No : QuoteStart::Maybe;
    return state;
}

template <bool allow_single_quotes>
void skipRowImpl(ReadBuffer & istr, const FormatSettings & format_settings)
{
    bool quotes = false;
    QuoteStart quote_start = detectInitialBomQuoteStart(istr);
    [[maybe_unused]] char quote_char = '"';
    const bool whitespace_is_skipped = format_settings.csv.trim_whitespaces && !format_settings.csv.allow_whitespace_or_tab_as_delimiter;

    while (!istr.eof())
    {
        if (quotes)
        {
            char * pos = nullptr;
            if constexpr (allow_single_quotes)
                pos = (quote_char == '"') ? find_first_symbols<'"'>(istr.position(), istr.buffer().end()) : find_first_symbols<'\''>(istr.position(), istr.buffer().end());
            else
                pos = find_first_symbols<'"'>(istr.position(), istr.buffer().end());
            istr.position() = pos;

            if (pos > istr.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == istr.buffer().end())
                continue;

            const char expected_quote = allow_single_quotes ? quote_char : '"';
            if (*pos == expected_quote)
            {
                ++istr.position();
                if (!istr.eof() && *istr.position() == expected_quote)
                    ++istr.position();
                else
                {
                    quotes = false;
                    quote_start = QuoteStart::No;
                }
            }
        }
        else
        {
            const char * span_start = istr.position();
            char * pos = nullptr;
            if constexpr (allow_single_quotes)
                pos = find_first_symbols<'"', '\'', '\r', '\n'>(istr.position(), istr.buffer().end());
            else
                pos = find_first_symbols<'"', '\r', '\n'>(istr.position(), istr.buffer().end());
            istr.position() = pos;

            if (pos > istr.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");

            /// Check newline first so the common unquoted row-end path avoids quote-start bookkeeping.
            if (pos < istr.buffer().end() && *pos == '\n') [[likely]]
            {
                ++istr.position();
                if (!istr.eof() && *istr.position() == '\r')
                    ++istr.position();
                return;
            }

            if (pos != span_start)
            {
                /// Fast path, same result as updateQuoteStart: a span that ends right after a delimiter is a field start.
                if (*(pos - 1) == format_settings.csv.delimiter)
                    quote_start = QuoteStart::Yes;
                else
                    quote_start = updateQuoteStart(
                        span_start, pos, quote_start,
                        format_settings.csv.delimiter, format_settings.csv.tuple_delimiter, whitespace_is_skipped);
            }

            if (pos == istr.buffer().end())
                continue;

            if (*pos == '"' || (allow_single_quotes && *pos == '\''))
            {
                if constexpr (allow_single_quotes)
                {
                    quotes = (*pos == '"') ? quote_start != QuoteStart::No : quote_start == QuoteStart::Yes;
                    if (quotes)
                        quote_char = *pos;
                }
                else
                {
                    quotes = quote_start != QuoteStart::No;
                }
                quote_start = QuoteStart::No;
                ++istr.position();
                continue;
            }

            /// `*pos == '\r'`
            ++istr.position();
            /// `\r\n` is a single line ending even if a bare `\r` is allowed, as in `skipEndOfLine`.
            if (!istr.eof() && *istr.position() == '\n')
            {
                ++istr.position();
                return;
            }
            if (format_settings.csv.allow_cr_end_of_line)
                return;
            if (quote_start == QuoteStart::Yes)
                quote_start = QuoteStart::Maybe;
        }
    }
}

}

void CSVFormatReader::skipRow()
{
    if (format_settings.csv.allow_single_quotes)
        skipRowImpl<true>(*buf, format_settings);
    else
        skipRowImpl<false>(*buf, format_settings);
}

size_t CSVFormatReader::skipRows(size_t max_rows)
{
    /// With `skip_trailing_empty_lines`, the empty lines at the end of the data are not rows, and where the end is
    /// is known only to `checkForSuffix`. The delimiter must not be a character that has its own meaning for the rows.
    constexpr std::string_view special_characters = "\"\r\n";
    const auto & csv = format_settings.csv;
    if (csv.skip_trailing_empty_lines || special_characters.contains(csv.delimiter))
        return 0;

    ReadBuffer & istr = *buf;
    const auto skipped = DelimitedTextFieldIndex::skipRowsCSV(istr.position(), istr.buffer().end(), max_rows, csv.delimiter);
    istr.position() = const_cast<char *>(skipped.end);
    return skipped.rows;}

static void skipEndOfLine(ReadBuffer & in, bool allow_cr_end_of_line)
{
    /// \n (Unix) or \r\n (DOS/Windows) or \n\r (Mac OS Classic)

    if (*in.position() == '\n')
    {
        ++in.position();
        if (!in.eof() && *in.position() == '\r')
            ++in.position();
    }
    else if (*in.position() == '\r')
    {
        ++in.position();
        if (!in.eof() && *in.position() == '\n')
            ++in.position();
        else if (!allow_cr_end_of_line)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot parse CSV format: found \\r (CR) not followed by \\n (LF)."
                " Line must end by \\n (LF) or \\r\\n (CR LF) or \\n\\r.");
    }
    else if (!in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected end of line");
}

/// Skip `whitespace` symbols allowed in CSV.
static inline void skipWhitespacesAndTabs(ReadBuffer & in, const bool & allow_whitespace_or_tab_as_delimiter)
{
    if (allow_whitespace_or_tab_as_delimiter)
    {
        return;
    }
    while (!in.eof() && (*in.position() == ' ' || *in.position() == '\t'))
        ++in.position();
}

CSVFormatReader::CSVFormatReader(PeekableReadBuffer & buf_, const FormatSettings & format_settings_) : FormatWithNamesAndTypesReader(buf_, format_settings_), buf(&buf_)
{
}

void CSVFormatReader::skipFieldDelimiter()
{
    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    assertChar(format_settings.csv.delimiter, *buf);
}

template <bool read_string>
String CSVFormatReader::readCSVFieldIntoString()
{
    if (format_settings.csv.trim_whitespaces) [[likely]]
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);

    String field;
    if constexpr (read_string)
        readCSVString(field, *buf, format_settings.csv);
    else
        readCSVField(field, *buf, format_settings.csv);
    return field;
}

void CSVFormatReader::skipFieldFrom(ReadBuffer & istr)
{
    skipWhitespacesAndTabs(istr, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    NullOutput out;
    readCSVStringInto(out, istr, format_settings.csv);
}

void CSVFormatReader::skipRowEndDelimiter()
{
    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);

    if (buf->eof())
        return;

    /// we support the extra delimiter at the end of the line
    if (*buf->position() == format_settings.csv.delimiter)
        ++buf->position();

    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    if (buf->eof())
        return;

    skipEndOfLine(*buf, format_settings.csv.allow_cr_end_of_line);
}

void CSVFormatReader::skipHeaderRow()
{
    do
    {
        skipField();
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    } while (checkChar(format_settings.csv.delimiter, *buf));

    skipRowEndDelimiter();
}

template <bool is_header>
VectorWithMemoryTracking<String> CSVFormatReader::readRowImpl()
{
    VectorWithMemoryTracking<String> fields;
    do
    {
        fields.push_back(readCSVFieldIntoString<is_header>());
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    } while (checkChar(format_settings.csv.delimiter, *buf));

    skipRowEndDelimiter();
    return fields;
}

bool CSVFormatReader::parseFieldDelimiterWithDiagnosticInfo(WriteBuffer & out)
{
    const char delimiter = format_settings.csv.delimiter;

    try
    {
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
        assertChar(delimiter, *buf);
    }
    catch (const DB::Exception &)
    {
        if (*buf->position() == '\n' || *buf->position() == '\r')
        {
            out << "ERROR: Line feed found where delimiter (" << delimiter
                << ") is expected."
                   " It's like your file has less columns than expected.\n"
                   "And if your file has the right number of columns, maybe it has unescaped quotes in values.\n";
        }
        else
        {
            out << "ERROR: There is no delimiter (" << delimiter << "). ";
            verbosePrintString(buf->position(), buf->position() + 1, out);
            out << " found instead.\n";
        }
        return false;
    }

    return true;
}

bool CSVFormatReader::parseRowEndWithDiagnosticInfo(WriteBuffer & out)
{
    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);

    if (buf->eof())
        return true;

    /// we support the extra delimiter at the end of the line
    if (*buf->position() == format_settings.csv.delimiter)
    {
        ++buf->position();
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
        if (buf->eof())
            return true;
    }

    if (!buf->eof() && *buf->position() != '\n' && *buf->position() != '\r')
    {
        out << "ERROR: There is no line feed. ";
        verbosePrintString(buf->position(), buf->position() + 1, out);
        out << " found instead.\n"
               " It's like your file has more columns than expected.\n"
               "And if your file has the right number of columns, maybe it has an unquoted string value with a comma.\n";

        return false;
    }

    skipEndOfLine(*buf, format_settings.csv.allow_cr_end_of_line);
    return true;
}

void CSVFormatReader::setDataTypes(const DataTypes & types)
{
    skip_whitespaces_before_field.resize(types.size());
    keep_empty_value_for_field.resize(types.size());
    null_as_default_for_field.resize(types.size());
    default_insert_trivial_for_field.resize(types.size());
    for (size_t i = 0; i != types.size(); ++i)
    {
        default_insert_trivial_for_field[i] = types[i]->isDefaultInsertTrivial();

        skip_whitespaces_before_field[i]
            = format_settings.csv.trim_whitespaces || !isStringOrFixedString(removeNullable(types[i]));

        /// Same condition as the one `readField` used to compute for every empty field.
        keep_empty_value_for_field[i] = format_settings.csv.missing_nullable_as_empty_string
            && isNullableOrLowCardinalityNullable(types[i]) && isString(removeLowCardinalityAndNullable(types[i]));

        null_as_default_for_field[i] = format_settings.null_as_default && !isNullableOrLowCardinalityNullable(types[i])
            && !isCSVSeparateColumnsTuple(types[i], format_settings);
    }
}

template <typename Buffer>
ALWAYS_INLINE bool CSVFormatReader::readFieldFrom(
    Buffer & istr,
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    size_t column_index)
{
    chassert(column_index < skip_whitespaces_before_field.size());
    if (skip_whitespaces_before_field[column_index]) [[likely]]
        skipWhitespacesAndTabs(istr, format_settings.csv.allow_whitespace_or_tab_as_delimiter);

    /// A field is empty if it is followed by the field delimiter or the end of the row.
    /// The row can end before the last file column with `input_format_csv_allow_variable_number_of_columns`.
    const bool is_empty_field = istr.eof() || *istr.position() == format_settings.csv.delimiter
        || *istr.position() == '\n'
        || (*istr.position() == '\r' && (format_settings.csv.allow_cr_end_of_line || isCRAtEndOfRow(istr)));

    /// Note: Tuples are serialized in CSV as separate columns, but with empty_as_default or null_as_default
    /// only one empty or NULL column will be expected
    if (format_settings.csv.empty_as_default && is_empty_field)
    {
        /// Treat empty unquoted column value as default value, if
        /// specified in the settings. Tuple columns might seem
        /// problematic, because they are never quoted but still contain
        /// commas, which might be also used as delimiters. However,
        /// they do not contain empty unquoted fields, so this check
        /// works for tuples as well (a Nullable(Tuple) is written as a
        /// single quoted field, so an empty field means the default).
        ///
        /// Exception: with `input_format_csv_missing_nullable_as_empty_string`, a missing value of
        /// `Nullable(String)` (including its low-cardinality form `LowCardinality(Nullable(String))`)
        /// should be read as an empty string instead of NULL, so it must fall through to normal
        /// deserialization.
        chassert(column_index < keep_empty_value_for_field.size());
        bool keep_empty_value = keep_empty_value_for_field[column_index];

        if (!keep_empty_value)
        {
            chassert(column_index < default_insert_trivial_for_field.size());
            if (default_insert_trivial_for_field[column_index])
                column.insertDefault();
            else
                type->insertDefaultInto(column);
            return false;
        }
    }

    chassert(column_index < null_as_default_for_field.size());
    const bool null_as_default = null_as_default_for_field[column_index];
    if (format_settings.csv.use_default_on_bad_values)
        return readFieldOrDefault(istr, column, type, serialization, null_as_default);
    return readFieldImpl(istr, column, type, serialization, null_as_default);
}

bool CSVFormatReader::readField(
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    bool /*is_last_file_column*/,
    const String & /*column_name*/,
    size_t column_index)
{
    return readFieldFrom(*buf, column, type, serialization, column_index);
}

namespace
{

class CSVBatchFieldReader final : public DelimitedTextBatchReader::FieldReader
{
public:
    CSVBatchFieldReader(CSVFormatReader & reader_, const DataTypes & data_types_, const Serializations & serializations_)
        : reader(reader_), data_types(data_types_), serializations(serializations_)
    {
    }

    /// The whitespace after a field is skipped before the delimiter is expected.
    bool readField(ReadBuffer & istr, IColumn & column, size_t column_index) override
    {
        const bool res = reader.readFieldFrom(istr, column, data_types[column_index], serializations[column_index], column_index);
        skipWhitespacesAndTabs(istr, false);
        return res;
    }

    void skipField(ReadBuffer & istr) override
    {
        reader.skipFieldFrom(istr);
        skipWhitespacesAndTabs(istr, false);
    }

private:
    CSVFormatReader & reader;
    const DataTypes & data_types;
    const Serializations & serializations;
};

}

bool CSVFormatReader::canReadRowsInBatches() const
{
    /// The readers of other formats that are based on this one can have other rules.
    if (typeid(*this) != typeid(CSVFormatReader))
        return false;

    const auto & csv = format_settings.csv;

    /// The boundaries of the fields are found for the usual dialect only: a single character as the delimiter,
    /// double quotes, rows that end with `\n` or `\r\n`.
    if (!csv.custom_delimiter.empty()
        || !csv.allow_double_quotes
        || csv.allow_single_quotes
        || csv.allow_whitespace_or_tab_as_delimiter
        || csv.allow_cr_end_of_line
        || csv.skip_trailing_empty_lines
        || csv.use_default_on_bad_values)
        return false;

    constexpr std::string_view special_characters = "\"\r\n \t";
    const char delimiter = csv.delimiter;
    if (special_characters.contains(delimiter))
        return false;

    /// A delimiter that can be a part of a number or of a date: the readers of the values do not stop at it.
    if (isAlphaNumericASCII(delimiter) || delimiter == '+' || delimiter == '-' || delimiter == '.' || delimiter == ':')
        return false;

    /// The boundaries of the fields are found before it is known which of them are NULL.
    const String & null_representation = csv.null_representation;
    if (null_representation.contains(delimiter) || null_representation.find_first_of(special_characters) != String::npos)
        return false;

    /// The readers of fields compare the text with the representation of NULL as with a C string, up to its first zero byte
    /// (see `checkString`), and the batches compare it as a whole.
    return !null_representation.contains('\0');
}

std::unique_ptr<DelimitedTextBatchReader> CSVFormatReader::createBatchReader(
    const DataTypes & data_types, const Serializations & serializations, const ColumnMapping & column_mapping)
{
    const auto & csv = format_settings.csv;

    DelimitedTextBatchReader::Settings settings;
    settings.format = DelimitedTextBatchReader::Format::CSV;
    settings.csv_delimiter = csv.delimiter;
    settings.empty_as_default = csv.empty_as_default;
    settings.check_integer_overflow = format_settings.check_integer_text_overflow;
    settings.saturate_date_time_overflow = !format_settings.throwOnDateTimeOverflow();
    settings.date_time_best_effort = format_settings.date_time_input_format != FormatSettings::DateTimeInputFormat::Basic;
    settings.null_representation = csv.null_representation;

    VectorWithMemoryTracking<DelimitedTextBatchReader::ColumnSettings> column_settings(data_types.size());
    for (size_t i = 0; i < column_settings.size(); ++i)
    {
        column_settings[i].null_as_default = null_as_default_for_field[i];
        column_settings[i].keep_empty_value = keep_empty_value_for_field[i];
    }

    return std::make_unique<DelimitedTextBatchReader>(
        settings,
        std::make_unique<CSVBatchFieldReader>(*this, data_types, serializations),
        data_types,
        serializations,
        column_mapping,
        column_settings);
}

bool CSVFormatReader::readFieldImpl(
    ReadBuffer & istr, DB::IColumn & column, const DB::DataTypePtr & type, const DB::SerializationPtr & serialization, bool null_as_default)
{
    if (null_as_default)
    {
        /// If value is null but type is not nullable then use default value instead.
        return SerializationNullable::deserializeNullAsDefaultOrNestedTextCSV(column, istr, format_settings, serialization, type.get());
    }

    /// Read the column normally.
    serialization->deserializeTextCSV(column, istr, format_settings);
    return true;
}

bool CSVFormatReader::readFieldOrDefault(
    ReadBuffer & istr, DB::IColumn & column, const DB::DataTypePtr & type, const DB::SerializationPtr & serialization, bool null_as_default)
{
    String field;
    readCSVField(field, istr, format_settings.csv);
    ReadBufferFromString tmp_buf(field);
    bool is_bad_value = false;
    bool res = false;

    size_t col_size = column.size();
    try
    {
        res = readFieldImpl(tmp_buf, column, type, serialization, null_as_default);
        /// Check if we parsed the whole field successfully.
        if (!field.empty() && !tmp_buf.eof())
            is_bad_value = true;
    }
    catch (const Exception &)
    {
        is_bad_value = true;
    }

    if (!is_bad_value)
        return res;

    if (column.size() == col_size + 1)
        column.popBack(1);
    type->insertDefaultInto(column);
    return false;
}

void CSVFormatReader::skipPrefixBeforeHeader()
{
    for (size_t i = 0; i != format_settings.csv.skip_first_lines; ++i)
    {
        if (buf->eof())
            break;
        readRow();
    }
}

void CSVFormatReader::setReadBuffer(ReadBuffer & in_)
{
    buf = assert_cast<PeekableReadBuffer *>(&in_);
    FormatWithNamesAndTypesReader::setReadBuffer(*buf);
}

bool CSVFormatReader::checkForSuffix()
{
    if (!format_settings.csv.skip_trailing_empty_lines)
        return buf->eof();

    PeekableReadBufferCheckpoint checkpoint(*buf);
    while (checkChar('\n', *buf) || checkChar('\r', *buf));
    if (buf->eof())
        return true;

    buf->rollbackToCheckpoint();
    return false;
}

bool CSVFormatReader::checkForEndOfRow()
{
    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    return buf->eof() || *buf->position() == '\n'
        || (*buf->position() == '\r' && (format_settings.csv.allow_cr_end_of_line || isCRAtEndOfRow(*buf)));
}

CSVSchemaReader::CSVSchemaReader(ReadBuffer & in_, bool with_names_, bool with_types_, const FormatSettings & format_settings_)
    : FormatWithNamesAndTypesSchemaReader(
        buf,
        format_settings_,
        with_names_,
        with_types_,
        &reader,
        getDefaultDataTypeForEscapingRule(FormatSettings::EscapingRule::CSV),
        format_settings_.csv.try_detect_header)
    , buf(in_)
    , reader(buf, format_settings_)
{
}

std::optional<std::pair<VectorWithMemoryTracking<String>, DataTypes>> CSVSchemaReader::readRowAndGetFieldsAndDataTypes()
{
    if (buf.eof())
        return {};

    auto fields = reader.readRow();
    auto data_types = tryInferDataTypesByEscapingRule(fields, format_settings, FormatSettings::EscapingRule::CSV);
    return std::make_pair(std::move(fields), std::move(data_types));
}

std::optional<DataTypes> CSVSchemaReader::readRowAndGetDataTypesImpl()
{
    auto fields_with_types = readRowAndGetFieldsAndDataTypes();
    if (!fields_with_types)
        return {};
    return std::move(fields_with_types->second);
}


void registerInputFormatCSV(FormatFactory & factory);
void registerInputFormatCSV(FormatFactory & factory)
{
    auto register_func = [&](const String & format_name, bool with_names, bool with_types)
    {
        factory.registerInputFormat(format_name, [with_names, with_types](
            ReadBuffer & buf,
            const Block & sample,
            IRowInputFormat::Params params,
            const FormatSettings & settings)
        {
            return std::make_shared<CSVRowInputFormat>(std::make_shared<const Block>(sample), buf, std::move(params), with_names, with_types, settings);
        }, /*supports_reset_parser=*/ true);
        factory.markInputFormatIsText(format_name);
    };

    registerWithNamesAndTypes("CSV", register_func);

    factory.setDocumentation("CSV", Documentation{
        .description = R"DOCS_MD(
## Description {#description}

Comma Separated Values format ([RFC](https://tools.ietf.org/html/rfc4180)).
When formatting, rows are enclosed in double quotes. A double quote inside a string is output as two double quotes in a row. 
There are no other rules for escaping characters. 

- Date and date-time are enclosed in double quotes. 
- Numbers are output without quotes.
- Values are separated by a delimiter character, which is `,` by default. The delimiter character is defined in the setting [format_csv_delimiter](/reference/settings/formats/format-csv#format_csv_delimiter).
- Rows are separated using the Unix line feed (LF). 
- Arrays are serialized in CSV as follows: 
  - first, the array is serialized to a string as in TabSeparated format
  - The resulting string is output to CSV in double quotes.
- Tuples in CSV format are serialized as separate columns (that is, their nesting in the tuple is lost).

```bash
$ clickhouse-client --format_csv_delimiter="|" --query="INSERT INTO test.csv FORMAT CSV" < data.csv
```

<Note>
By default, the delimiter is `,` 
See the [format_csv_delimiter](/reference/settings/formats/format-csv#format_csv_delimiter) setting for more information.
</Note>

When parsing, all values can be parsed either with or without quotes. Both double and single quotes are supported.

Rows can also be arranged without quotes. In this case, they are parsed up to the delimiter character or line feed (CR or LF).
However, in violation of the RFC, when parsing rows without quotes, the leading and trailing spaces and tabs are ignored.
The line feed supports: Unix (LF), Windows (CR LF) and Mac OS Classic (CR LF) types.

`NULL` is formatted according to setting [format_csv_null_representation](/reference/settings/formats/format-csv#format_csv_null_representation) (the default value is `\N`).

In the input data, `ENUM` values can be represented as names or as ids. 
First, we try to match the input value to the ENUM name. 
If we fail and the input value is a number, we try to match this number to the ENUM id.
If input data contains only ENUM ids, it's recommended to enable the setting [input_format_csv_enum_as_number](/reference/settings/formats/input-format#input_format_csv_enum_as_number) to optimize `ENUM` parsing.

## Example usage {#example-usage}

## Format settings {#format-settings}

| Setting                                                                                                                                                            | Description                                                                                                        | Default | Notes                                                                                                                                                                                        |
|--------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [format_csv_delimiter](/reference/settings/formats/format-csv#format_csv_delimiter)                                                                     | the character to be considered as a delimiter in CSV data.                                                         | `,`     |                                                                                                                                                                                              |
| [format_csv_allow_single_quotes](/reference/settings/formats/format-csv#format_csv_allow_single_quotes)                                                 | allow strings in single quotes.                                                                                    | `true`  |                                                                                                                                                                                              |
| [format_csv_allow_double_quotes](/reference/settings/formats/format-csv#format_csv_allow_double_quotes)                                                 | allow strings in double quotes.                                                                                    | `true`  |                                                                                                                                                                                              |
| [format_csv_null_representation](/reference/settings/formats/format-csv#format_csv_null_representation)                                             | custom NULL representation in CSV format.                                                                          | `\N`    |                                                                                                                                                                                              |
| [input_format_csv_empty_as_default](/reference/settings/formats/input-format#input_format_csv_empty_as_default)                                           | treat empty fields in CSV input as default values.                                                                 | `true`  | For complex default expressions, [input_format_defaults_for_omitted_fields](/reference/settings/formats/input-format#input_format_defaults_for_omitted_fields) must be enabled too. |
| [input_format_csv_missing_nullable_as_empty_string](/reference/settings/formats/input-format#input_format_csv_missing_nullable_as_empty_string)                           | read a missing value of `Nullable(String)` as an empty string instead of NULL, regardless of `input_format_csv_empty_as_default`. | `false` |                                                                                                                                                                                              |
| [input_format_csv_enum_as_number](/reference/settings/formats/input-format#input_format_csv_enum_as_number)                                               | treat inserted enum values in CSV formats as enum indices.                                                         | `false` |                                                                                                                                                                                              |
| [input_format_csv_use_best_effort_in_schema_inference](/reference/settings/formats/input-format#input_format_csv_use_best_effort_in_schema_inference)     | use some tweaks and heuristics to infer schema in CSV format. If disabled, all fields will be inferred as Strings. | `true`  |                                                                                                                                                                                              |
| [input_format_csv_arrays_as_nested_csv](/reference/settings/formats/input-format#input_format_csv_arrays_as_nested_csv)                                   | when reading Array from CSV, expect that its elements were serialized in nested CSV and then put into string.      | `false` |                                                                                                                                                                                              |
| [output_format_csv_crlf_end_of_line](/reference/settings/formats/output-format#output_format_csv_crlf_end_of_line)                                         | if it is set to true, end of line in CSV output format will be `\r\n` instead of `\n`.                             | `false` |                                                                                                                                                                                              |
| [input_format_csv_skip_first_lines](/reference/settings/formats/input-format#input_format_csv_skip_first_lines)                                           | skip the specified number of lines at the beginning of data.                                                       | `0`     |                                                                                                                                                                                              |
| [input_format_csv_detect_header](/reference/settings/formats/input-format#input_format_csv_detect_header)                                                 | automatically detect header with names and types in CSV format.                                                    | `true`  |                                                                                                                                                                                              |
| [input_format_csv_skip_trailing_empty_lines](/reference/settings/formats/input-format#input_format_csv_skip_trailing_empty_lines)                         | skip trailing empty lines at the end of data.                                                                      | `false` |                                                                                                                                                                                              |
| [input_format_csv_trim_whitespaces](/reference/settings/formats/input-format#input_format_csv_trim_whitespaces)                                           | trim spaces and tabs in non-quoted CSV strings.                                                                    | `true`  |                                                                                                                                                                                              |
| [input_format_csv_allow_whitespace_or_tab_as_delimiter](/reference/settings/formats/input-format#input_format_csv_allow_whitespace_or_tab_as_delimiter)   | Allow to use whitespace or tab as field delimiter in CSV strings.                                                  | `false` |                                                                                                                                                                                              |
| [input_format_csv_allow_variable_number_of_columns](/reference/settings/formats/input-format#input_format_csv_allow_variable_number_of_columns)           | allow variable number of columns in CSV format, ignore extra columns and use default values on missing columns.    | `false` |                                                                                                                                                                                              |
| [input_format_csv_use_default_on_bad_values](/reference/settings/formats/input-format#input_format_csv_use_default_on_bad_values)                         | Allow to set default value to column when CSV field deserialization failed on bad value.                           | `false` |                                                                                                                                                                                              |
| [input_format_csv_try_infer_numbers_from_strings](/reference/settings/formats/input-format#input_format_csv_try_infer_numbers_from_strings)               | Try to infer numbers from string fields while schema inference.                                                    | `false` |                                                                                                                                                                                              |
)DOCS_MD"});

    factory.setDocumentation("CSVWithNames", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

Also prints the header row with column names, similar to [TabSeparatedWithNames](/reference/formats/TabSeparated/TabSeparatedWithNames).

## Example usage {#example-usage}

### Inserting data {#inserting-data}

<Tip>
Starting from [version](https://github.com/ClickHouse/ClickHouse/releases) 23.1, ClickHouse will automatically detect headers in CSV files when using the `CSV` format, so it is not necessary to use `CSVWithNames` or `CSVWithNamesAndTypes`.
</Tip>

Using the following CSV file, named as `football.csv`:

```csv
date,season,home_team,away_team,home_team_goals,away_team_goals
2022-04-30,2021,Sutton United,Bradford City,1,4
2022-04-30,2021,Swindon Town,Barrow,2,1
2022-04-30,2021,Tranmere Rovers,Oldham Athletic,2,0
2022-05-02,2021,Salford City,Mansfield Town,2,2
2022-05-02,2021,Port Vale,Newport County,1,2
2022-05-07,2021,Barrow,Northampton Town,1,3
2022-05-07,2021,Bradford City,Carlisle United,2,0
2022-05-07,2021,Bristol Rovers,Scunthorpe United,7,0
2022-05-07,2021,Exeter City,Port Vale,0,1
2022-05-07,2021,Harrogate Town A.F.C.,Sutton United,0,2
2022-05-07,2021,Hartlepool United,Colchester United,0,2
2022-05-07,2021,Leyton Orient,Tranmere Rovers,0,1
2022-05-07,2021,Mansfield Town,Forest Green Rovers,2,2
2022-05-07,2021,Newport County,Rochdale,0,2
2022-05-07,2021,Oldham Athletic,Crawley Town,3,3
2022-05-07,2021,Stevenage Borough,Salford City,4,2
2022-05-07,2021,Walsall,Swindon Town,0,3
```

Create a table:

```sql
CREATE TABLE football
(
    `date` Date,
    `season` Int16,
    `home_team` LowCardinality(String),
    `away_team` LowCardinality(String),
    `home_team_goals` Int8,
    `away_team_goals` Int8
)
ENGINE = MergeTree
ORDER BY (date, home_team);
```

Insert data using the `CSVWithNames` format:

```sql
INSERT INTO football FROM INFILE 'football.csv' FORMAT CSVWithNames;
```

### Reading data {#reading-data}

Read data using the `CSVWithNames` format:

```sql
SELECT *
FROM football
FORMAT CSVWithNames
```

The output will be a CSV with a single header row:

```csv
"date","season","home_team","away_team","home_team_goals","away_team_goals"
"2022-04-30",2021,"Sutton United","Bradford City",1,4
"2022-04-30",2021,"Swindon Town","Barrow",2,1
"2022-04-30",2021,"Tranmere Rovers","Oldham Athletic",2,0
"2022-05-02",2021,"Port Vale","Newport County",1,2
"2022-05-02",2021,"Salford City","Mansfield Town",2,2
"2022-05-07",2021,"Barrow","Northampton Town",1,3
"2022-05-07",2021,"Bradford City","Carlisle United",2,0
"2022-05-07",2021,"Bristol Rovers","Scunthorpe United",7,0
"2022-05-07",2021,"Exeter City","Port Vale",0,1
"2022-05-07",2021,"Harrogate Town A.F.C.","Sutton United",0,2
"2022-05-07",2021,"Hartlepool United","Colchester United",0,2
"2022-05-07",2021,"Leyton Orient","Tranmere Rovers",0,1
"2022-05-07",2021,"Mansfield Town","Forest Green Rovers",2,2
"2022-05-07",2021,"Newport County","Rochdale",0,2
"2022-05-07",2021,"Oldham Athletic","Crawley Town",3,3
"2022-05-07",2021,"Stevenage Borough","Salford City",4,2
"2022-05-07",2021,"Walsall","Swindon Town",0,3
```

## Format settings {#format-settings}

<Note>
If setting [`input_format_with_names_use_header`](/reference/settings/formats/input-format#input_format_with_names_use_header) is set to `1`,
the columns from input data will be mapped to the columns from the table by their names, columns with unknown names will be skipped if setting [input_format_skip_unknown_fields](/reference/settings/formats/input-format#input_format_skip_unknown_fields) is set to `1`.
Otherwise, the first row will be skipped.
</Note>
)DOCS_MD"});

    factory.setDocumentation("CSVWithNamesAndTypes", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

Also prints two header rows with column names and types, similar to [TabSeparatedWithNamesAndTypes](/reference/formats/TabSeparated/TabSeparatedWithNamesAndTypes).

## Example usage {#example-usage}

### Inserting data {#inserting-data}

<Tip>
Starting from [version](https://github.com/ClickHouse/ClickHouse/releases) 23.1, ClickHouse will automatically detect headers in CSV files when using the `CSV` format, so it is not necessary to use `CSVWithNames` or `CSVWithNamesAndTypes`.
</Tip>

Using the following CSV file, named as `football_types.csv`:

```csv
date,season,home_team,away_team,home_team_goals,away_team_goals
Date,Int16,LowCardinality(String),LowCardinality(String),Int8,Int8
2022-04-30,2021,Sutton United,Bradford City,1,4
2022-04-30,2021,Swindon Town,Barrow,2,1
2022-04-30,2021,Tranmere Rovers,Oldham Athletic,2,0
2022-05-02,2021,Salford City,Mansfield Town,2,2
2022-05-02,2021,Port Vale,Newport County,1,2
2022-05-07,2021,Barrow,Northampton Town,1,3
2022-05-07,2021,Bradford City,Carlisle United,2,0
2022-05-07,2021,Bristol Rovers,Scunthorpe United,7,0
2022-05-07,2021,Exeter City,Port Vale,0,1
2022-05-07,2021,Harrogate Town A.F.C.,Sutton United,0,2
2022-05-07,2021,Hartlepool United,Colchester United,0,2
2022-05-07,2021,Leyton Orient,Tranmere Rovers,0,1
2022-05-07,2021,Mansfield Town,Forest Green Rovers,2,2
2022-05-07,2021,Newport County,Rochdale,0,2
2022-05-07,2021,Oldham Athletic,Crawley Town,3,3
2022-05-07,2021,Stevenage Borough,Salford City,4,2
2022-05-07,2021,Walsall,Swindon Town,0,3
```

Create a table:

```sql
CREATE TABLE football
(
    `date` Date,
    `season` Int16,
    `home_team` LowCardinality(String),
    `away_team` LowCardinality(String),
    `home_team_goals` Int8,
    `away_team_goals` Int8
)
ENGINE = MergeTree
ORDER BY (date, home_team);
```

Insert data using the `CSVWithNamesAndTypes` format:

```sql
INSERT INTO football FROM INFILE 'football_types.csv' FORMAT CSVWithNamesAndTypes;
```

### Reading data {#reading-data}

Read data using the `CSVWithNamesAndTypes` format:

```sql
SELECT *
FROM football
FORMAT CSVWithNamesAndTypes
```

The output will be a CSV with a two header rows for column names and types:

```csv
"date","season","home_team","away_team","home_team_goals","away_team_goals"
"Date","Int16","LowCardinality(String)","LowCardinality(String)","Int8","Int8"
"2022-04-30",2021,"Sutton United","Bradford City",1,4
"2022-04-30",2021,"Swindon Town","Barrow",2,1
"2022-04-30",2021,"Tranmere Rovers","Oldham Athletic",2,0
"2022-05-02",2021,"Port Vale","Newport County",1,2
"2022-05-02",2021,"Salford City","Mansfield Town",2,2
"2022-05-07",2021,"Barrow","Northampton Town",1,3
"2022-05-07",2021,"Bradford City","Carlisle United",2,0
"2022-05-07",2021,"Bristol Rovers","Scunthorpe United",7,0
"2022-05-07",2021,"Exeter City","Port Vale",0,1
"2022-05-07",2021,"Harrogate Town A.F.C.","Sutton United",0,2
"2022-05-07",2021,"Hartlepool United","Colchester United",0,2
"2022-05-07",2021,"Leyton Orient","Tranmere Rovers",0,1
"2022-05-07",2021,"Mansfield Town","Forest Green Rovers",2,2
"2022-05-07",2021,"Newport County","Rochdale",0,2
"2022-05-07",2021,"Oldham Athletic","Crawley Town",3,3
"2022-05-07",2021,"Stevenage Borough","Salford City",4,2
"2022-05-07",2021,"Walsall","Swindon Town",0,3
```

## Format settings {#format-settings}

<Note>
If setting [input_format_with_names_use_header](/reference/settings/formats/input-format#input_format_with_names_use_header) is set to `1`,
the columns from input data will be mapped to the columns from the table by their names, columns with unknown names will be skipped if setting [input_format_skip_unknown_fields](/reference/settings/formats/input-format#input_format_skip_unknown_fields) is set to `1`.
Otherwise, the first row will be skipped.
</Note>

<Note>
If setting [input_format_with_types_use_header](/reference/settings/formats/input-format#input_format_with_types_use_header) is set to `1`,
the types from input data will be compared with the types of the corresponding columns from the table. Otherwise, the second row will be skipped.
</Note>
)DOCS_MD"});
}

template <bool allow_single_quotes>
static std::pair<bool, size_t> fileSegmentationEngineCSVWithBom(
    ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t min_rows, size_t max_rows, const FormatSettings & settings, bool bom_is_skipped)
{
    char * pos = in.position();
    bool quotes = false;
    [[maybe_unused]] char quote_char = '"';
    QuoteStart quote_start = detectInitialBomQuoteStart(in, memory, pos, bom_is_skipped);
    bool need_more_data = true;
    size_t number_of_rows = 0;
    const bool whitespace_is_skipped = settings.csv.trim_whitespaces && !settings.csv.allow_whitespace_or_tab_as_delimiter;

    if (max_rows && (max_rows < min_rows))
        max_rows = min_rows;

    /// The loop below finds every quote and every end of a row with a separate search, which is slow for short
    /// fields. So, at the start of a row, the next rows are skipped many at a time (see `skipRowsCSV`) if none
    /// of them can end the segment: neither by the number of rows, nor by the size. The loop does the rest
    /// as before: the rows that are not skipped, and the decision where the segment ends.
    /// After the rows that are skipped, the loop finds the end of the next row, the one that the skipping has
    /// stopped at. If too few rows are skipped to be worth it, or none, the loop also finds the ends of the rows
    /// after it: of one, then of twice as many every time.
    constexpr size_t min_rows_to_skip_at_once = 8;
    constexpr size_t max_rows_to_find_one_by_one = 64;
    constexpr std::string_view special_characters = "\"\r\n";
    const char delimiter = settings.csv.delimiter;
    const bool can_skip_rows = !special_characters.contains(delimiter);
    bool at_row_start = true;
    size_t rows_to_find_one_by_one = 0;
    size_t next_rows_to_find_one_by_one = 1;

    while (loadAtPosition(in, memory, pos) && need_more_data)
    {
        if (at_row_start && can_skip_rows)
        {
            if (rows_to_find_one_by_one)
            {
                --rows_to_find_one_by_one;
            }
            else
            {
                /// A skipped row ends before the last byte of the scanned text, so with the text scanned up to
                /// `min_bytes - 1` bytes of the segment the size of the segment after the row is less than `min_bytes`.
                const size_t segment_bytes = memory.size() + static_cast<size_t>(pos - in.position());
                const size_t bytes_to_scan = segment_bytes + 1 < min_bytes
                    ? std::min(static_cast<size_t>(in.buffer().end() - pos), min_bytes - segment_bytes - 1)
                    : 0;
                const size_t rows_to_skip = !max_rows
                    ? std::numeric_limits<size_t>::max()
                    : (max_rows > number_of_rows + 1 ? max_rows - number_of_rows - 1 : 0);

                const auto skipped = DelimitedTextFieldIndex::skipRowsCSV(pos, pos + bytes_to_scan, rows_to_skip, delimiter);
                if (skipped.rows)
                {
                    ProfileEvents::increment(ProfileEvents::TextFormatRowsSkippedInBatches, skipped.rows);
                    number_of_rows += skipped.rows;
                    pos = const_cast<char *>(skipped.end);
                    quote_start = QuoteStart::Yes;
                }

                if (skipped.rows >= min_rows_to_skip_at_once)
                {
                    next_rows_to_find_one_by_one = 1;
                }
                else
                {
                    rows_to_find_one_by_one = next_rows_to_find_one_by_one;
                    next_rows_to_find_one_by_one = std::min(next_rows_to_find_one_by_one * 2, max_rows_to_find_one_by_one);
                }
            }

            at_row_start = false;
        }

        if (quotes)
        {
            if constexpr (allow_single_quotes)
                pos = (quote_char == '"') ? find_first_symbols<'"'>(pos, in.buffer().end()) : find_first_symbols<'\''>(pos, in.buffer().end());
            else
                pos = find_first_symbols<'"'>(pos, in.buffer().end());
            if (pos > in.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == in.buffer().end())
                continue;

            const char expected_quote = allow_single_quotes ? quote_char : '"';
            if (*pos == expected_quote)
            {
                ++pos;
                if (loadAtPosition(in, memory, pos) && *pos == expected_quote)
                    ++pos;
                else
                {
                    quotes = false;
                    quote_start = QuoteStart::No;
                }
            }
        }
        else
        {
            const char * span_start = pos;
            if constexpr (allow_single_quotes)
                pos = find_first_symbols<'"', '\'', '\r', '\n'>(pos, in.buffer().end());
            else
                pos = find_first_symbols<'"', '\r', '\n'>(pos, in.buffer().end());
            if (pos > in.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");

            /// Check newline first so the common unquoted row-end path avoids quote-start bookkeeping.
            if (pos < in.buffer().end() && *pos == '\n') [[likely]]
            {
                ++pos;
                if (loadAtPosition(in, memory, pos) && *pos == '\r')
                    ++pos;
            }
            else
            {
                /// An empty span keeps the state, and a span that ends right after a delimiter is a field start:
                /// both give the same result as updateQuoteStart without calling it for every field.
                if (pos != span_start)
                {
                    if (*(pos - 1) == settings.csv.delimiter)
                        quote_start = QuoteStart::Yes;
                    else
                        quote_start = updateQuoteStart(
                            span_start, pos, quote_start,
                            settings.csv.delimiter, settings.csv.tuple_delimiter, whitespace_is_skipped);
                }

                if (pos == in.buffer().end())
                    continue;

                if (*pos == '"' || (allow_single_quotes && *pos == '\''))
                {
                    if constexpr (allow_single_quotes)
                    {
                        quotes = (*pos == '"') ? quote_start != QuoteStart::No : quote_start == QuoteStart::Yes;
                        if (quotes)
                            quote_char = *pos;
                    }
                    else
                    {
                        quotes = quote_start != QuoteStart::No;
                    }
                    quote_start = QuoteStart::No;
                    ++pos;
                    continue;
                }

                /// `*pos == '\r'`
                ++pos;
                /// A bare `\r` that is not a line ending is skipped as whitespace by some deserializers (e.g. tuples),
                /// so it must not change whether the next `"` starts a field.
                if (settings.csv.allow_cr_end_of_line)
                {
                    quote_start = QuoteStart::Yes;
                    continue;
                }
                if (loadAtPosition(in, memory, pos) && *pos == '\n')
                    ++pos;
                else
                {
                    if (quote_start == QuoteStart::Yes)
                        quote_start = QuoteStart::Maybe;
                    continue;
                }
            }

            quote_start = QuoteStart::Yes;
            ++number_of_rows;
            at_row_start = true;
            if ((number_of_rows >= min_rows)
                && ((memory.size() + static_cast<size_t>(pos - in.position()) >= min_bytes) || (number_of_rows == max_rows)))
                need_more_data = false;

        }
    }

    saveUpToPosition(in, memory, pos);
    return {loadAtPosition(in, memory, pos), number_of_rows};
}

std::pair<bool, size_t> fileSegmentationEngineCSVImpl(ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t min_rows, size_t max_rows, const FormatSettings & settings, bool bom_is_skipped)
{
    if (settings.csv.allow_single_quotes)
        return fileSegmentationEngineCSVWithBom<true>(in, memory, min_bytes, min_rows, max_rows, settings, bom_is_skipped);
    return fileSegmentationEngineCSVWithBom<false>(in, memory, min_bytes, min_rows, max_rows, settings, bom_is_skipped);
}

void registerFileSegmentationEngineCSV(FormatFactory & factory);
void registerFileSegmentationEngineCSV(FormatFactory & factory)
{
    auto register_func = [&](const String & format_name, bool with_names, bool)
    {
        static constexpr size_t min_rows = 3; /// Make it 3 for header auto detection (first 3 rows must be always in the same segment).
        factory.registerFileSegmentationEngineCreator(format_name, [with_names](const FormatSettings & settings) -> FormatFactory::FileSegmentationEngine
        {
            return [settings, with_names] (ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t max_rows)
            {
                return fileSegmentationEngineCSVImpl(in, memory, min_bytes, min_rows, max_rows, settings, with_names || settings.csv.try_detect_header);
            };
        });
    };

    registerWithNamesAndTypes("CSV", register_func);
    markFormatWithNamesAndTypesSupportsSamplingColumns("CSV", factory);
}

void registerCSVSchemaReader(FormatFactory & factory);
void registerCSVSchemaReader(FormatFactory & factory)
{
    auto register_func = [&](const String & format_name, bool with_names, bool with_types)
    {
        factory.registerSchemaReader(format_name, [with_names, with_types](ReadBuffer & buf, const FormatSettings & settings)
        {
            return std::make_shared<CSVSchemaReader>(buf, with_names, with_types, settings);
        });
        factory.registerAdditionalInfoForSchemaCacheGetter(format_name, [with_names](const FormatSettings & settings)
        {
            String result = getAdditionalFormatInfoByEscapingRule(settings, FormatSettings::EscapingRule::CSV);
            result += fmt::format(", skip_first_lines={}", settings.csv.skip_first_lines);
            /// These decide how the CSV text is split into rows and values, so they change the schema, the row count, or whether the file can be read at all.
            /// The ones that every CSV field reader depends on are in getAdditionalFormatInfoByEscapingRule.
            result += fmt::format(
                ", allow_variable_number_of_columns={}, skip_trailing_empty_lines={}, allow_whitespace_or_tab_as_delimiter={}",
                settings.csv.allow_variable_number_of_columns,
                settings.csv.skip_trailing_empty_lines,
                settings.csv.allow_whitespace_or_tab_as_delimiter);
            if (!with_names)
                result += fmt::format(", column_names_for_schema_inference={}, try_detect_header={}", settings.column_names_for_schema_inference, settings.csv.try_detect_header);
            return result;
        });
        if (!with_names && !with_types)
            factory.registerNumRowsDependOnColumnNamesChecker(format_name, [](const FormatSettings & settings) { return settings.csv.try_detect_header; });
    };

    registerWithNamesAndTypes("CSV", register_func);
}

}
