#include <array>
#include <typeinfo>

#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/Operators.h>

#include <Columns/IColumn.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Formats/verbosePrintString.h>
#include <Formats/registerWithNamesAndTypes.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/EscapingRuleUtils.h>
#include <Processors/Formats/Impl/CSVRowInputFormat.h>
#include <DataTypes/Serializations/SerializationDate.h>
#include <DataTypes/Serializations/SerializationDate32.h>
#include <DataTypes/Serializations/SerializationDateTime.h>
#include <DataTypes/Serializations/SerializationDecimal.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <Common/intExp.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>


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
        header_, std::make_shared<PeekableReadBuffer>(in_), params_, with_names_, with_types_, format_settings_)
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
        header_,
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
        header_,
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
    buf = std::make_unique<PeekableReadBuffer>(in_);
    RowInputFormatWithNamesAndTypes::setReadBuffer(*buf);
}

void CSVRowInputFormat::resetReadBuffer()
{
    buf.reset();
    RowInputFormatWithNamesAndTypes::resetReadBuffer();
}

void CSVFormatReader::skipRow()
{
    bool quotes = false;
    ReadBuffer & istr = *buf;

    while (!istr.eof())
    {
        if (quotes)
        {
            auto * pos = find_first_symbols<'"'>(istr.position(), istr.buffer().end());
            istr.position() = pos;

            if (pos > istr.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == istr.buffer().end())
                continue;
            if (*pos == '"')
            {
                ++istr.position();
                if (!istr.eof() && *istr.position() == '"')
                    ++istr.position();
                else
                    quotes = false;
            }
        }
        else
        {
            auto * pos = find_first_symbols<'"', '\r', '\n'>(istr.position(), istr.buffer().end());
            istr.position() = pos;

            if (pos > istr.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == istr.buffer().end())
                continue;

            if (*pos == '"')
            {
                quotes = true;
                ++istr.position();
                continue;
            }

            if (*pos == '\n')
            {
                ++istr.position();
                if (!istr.eof() && *istr.position() == '\r')
                    ++istr.position();
                return;
            }
            if (*pos == '\r')
            {
                ++istr.position();
                /// `\r\n` is a single line ending even if a bare `\r` is allowed, as in `skipEndOfLine`.
                if (!istr.eof() && *istr.position() == '\n')
                {
                    ++istr.position();
                    return;
                }
                if (format_settings.csv.allow_cr_end_of_line)
                    return;
            }
        }
    }
}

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

void CSVFormatReader::skipField()
{
    skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);
    NullOutput out;
    readCSVStringInto(out, *buf, format_settings.csv);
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
    for (size_t i = 0; i != types.size(); ++i)
    {
        skip_whitespaces_before_field[i]
            = format_settings.csv.trim_whitespaces || !isStringOrFixedString(removeNullable(types[i]));

        /// Same condition as the one `readField` used to compute for every empty field.
        keep_empty_value_for_field[i] = format_settings.csv.missing_nullable_as_empty_string
            && isNullableOrLowCardinalityNullable(types[i]) && isString(removeLowCardinalityAndNullable(types[i]));
    }
}

ALWAYS_INLINE bool CSVFormatReader::isEmptyField() const
{
    /// The common case, a field that starts with a value, without the calls below.
    if (buf->hasPendingData()) [[likely]]
    {
        const char c = *buf->position();
        if (c != format_settings.csv.delimiter && c != '\n' && c != '\r')
            return false;
    }

    return buf->eof() || *buf->position() == format_settings.csv.delimiter
        || *buf->position() == '\n'
        || (*buf->position() == '\r' && (format_settings.csv.allow_cr_end_of_line || isCRAtEndOfRow(*buf)));
}

bool CSVFormatReader::readField(
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    bool /*is_last_file_column*/,
    const String & /*column_name*/,
    size_t column_index)
{
    chassert(column_index < skip_whitespaces_before_field.size());
    if (skip_whitespaces_before_field[column_index]) [[likely]]
        skipWhitespacesAndTabs(*buf, format_settings.csv.allow_whitespace_or_tab_as_delimiter);

    /// The row can end before the last file column with `input_format_csv_allow_variable_number_of_columns`.
    const bool is_empty_field = isEmptyField();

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
            type->insertDefaultInto(column);
            return false;
        }
    }

    if (format_settings.csv.use_default_on_bad_values)
        return readFieldOrDefault(column, type, serialization);
    return readFieldImpl(*buf, column, type, serialization);
}

bool CSVFormatReader::readFieldImpl(ReadBuffer & istr, DB::IColumn & column, const DB::DataTypePtr & type, const DB::SerializationPtr & serialization)
{
    if (format_settings.null_as_default && !isNullableOrLowCardinalityNullable(type)
        && !isCSVSeparateColumnsTuple(type, format_settings))
    {
        /// If value is null but type is not nullable then use default value instead.
        return SerializationNullable::deserializeNullAsDefaultOrNestedTextCSV(column, istr, format_settings, serialization, type.get());
    }

    /// Read the column normally.
    serialization->deserializeTextCSV(column, istr, format_settings);
    return true;
}

bool CSVFormatReader::readFieldOrDefault(DB::IColumn & column, const DB::DataTypePtr & type, const DB::SerializationPtr & serialization)
{
    String field;
    readCSVField(field, *buf, format_settings.csv);
    ReadBufferFromString tmp_buf(field);
    bool is_bad_value = false;
    bool res = false;

    size_t col_size = column.size();
    try
    {
        res = readFieldImpl(tmp_buf, column, type, serialization);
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

namespace
{

/// Field kinds of the specialized row reader. `deserialize` does what `deserializeTextCSV` of the
/// serialization does, with a direct call instead of a virtual one.

/// An integer: `SerializationNumber<T>::deserializeTextCSV` is `readCSV` followed by `push_back`, inlined here.
template <typename T>
struct CSVIntegerField
{
    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings &, const ISerialization &)
    {
        T x;
        readCSV(x, istr);
        assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
    }
};

/// A type whose serialization is exactly `SerializationClass`: a non-virtual call of its `deserializeTextCSV`.
template <typename SerializationClass>
struct CSVSerializationField
{
    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, const ISerialization & serialization)
    {
        assert_cast<const SerializationClass &>(serialization).SerializationClass::deserializeTextCSV(column, istr, settings);
    }
};

/// A float: `deserializeTextCSV` of `SerializationNumber<T>` with the choice of the parser fixed at compile time.
template <typename T, bool precise>
struct CSVFloatField
{
    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings &, const ISerialization &)
    {
        if (istr.eof()) [[unlikely]]
            throwReadAfterEOF();

        const char maybe_quote = *istr.position();
        const bool quoted = maybe_quote == '\'' || maybe_quote == '\"';
        if (quoted)
            ++istr.position();

        T x;
        if constexpr (precise)
            readFloatTextPrecise(x, istr);
        else
            readFloatImpreciseForCompatibility(x, istr);

        if (quoted)
            assertChar(maybe_quote, istr);
        assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
    }
};

/// The position after an optional opening quote, which is stored in `quote` (or zero without one).
ALWAYS_INLINE inline const char * skipOpeningQuote(const char * pos, char & quote)
{
    quote = (*pos == '\'' || *pos == '\"') ? *pos : 0;
    return pos + (quote != 0);
}

/// `Decimal32` or `Decimal64` in the common shape `[quote][sign]digits[.digits][quote]`, followed within the
/// buffer by a byte that does not continue the number. Every other input, including the ones that are errors,
/// is left to `SerializationDecimal<T>::deserializeTextCSV` from the start of the field. For this shape that
/// function computes the same value: the fractional digits past the scale are truncated, and more significant
/// integer digits than `precision - scale` are an error.
template <typename T>
struct CSVDecimalField
{
    using NativeType = typename T::NativeType;
    static_assert(sizeof(NativeType) <= sizeof(UInt64));

    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, const ISerialization & serialization)
    {
        const auto & decimal_serialization = assert_cast<const SerializationDecimal<T> &>(serialization);
        NativeType value = 0;
        if (tryReadCommonShape(istr, decimal_serialization.getPrecision(), decimal_serialization.getScale(), value)) [[likely]]
            assert_cast<ColumnDecimal<T> &>(column).getData().push_back(T(value));
        else
            decimal_serialization.SerializationDecimal<T>::deserializeTextCSV(column, istr, settings);
    }

    static bool tryReadCommonShape(ReadBuffer & istr, UInt32 precision, UInt32 scale, NativeType & result)
    {
        if (!istr.hasPendingData())
            return false;

        const char * const end = istr.buffer().end();
        char quote = 0;
        const char * pos = skipOpeningQuote(istr.position(), quote);

        bool negative = false;
        if (pos < end && (*pos == '-' || *pos == '+'))
        {
            negative = *pos == '-';
            ++pos;
        }

        const char * const digits_begin = pos;
        while (pos < end && *pos == '0')
            ++pos;

        /// At most `precision - scale` significant integer digits: the value stays below `10^precision`.
        const char * const significant_begin = pos;
        const size_t max_integer_digits = precision - scale;
        UInt64 integer = 0;
        while (pos < end && isNumericASCII(*pos))
        {
            if (static_cast<size_t>(pos - significant_begin) == max_integer_digits)
                return false;
            integer = integer * 10 + static_cast<UInt64>(*pos - '0');
            ++pos;
        }
        bool has_digits = pos != digits_begin;

        UInt64 fraction = 0;
        UInt32 fraction_digits = 0;
        if (pos < end && *pos == '.')
        {
            ++pos;
            const char * const fraction_begin = pos;
            while (pos < end && isNumericASCII(*pos))
            {
                if (fraction_digits < scale)
                {
                    fraction = fraction * 10 + static_cast<UInt64>(*pos - '0');
                    ++fraction_digits;
                }
                ++pos;
            }
            has_digits |= pos != fraction_begin;
        }

        /// The end of the buffer, a second point or an exponent continue the number.
        if (!has_digits || pos == end || *pos == '.' || *pos == 'e' || *pos == 'E')
            return false;
        if (quote)
        {
            if (*pos != quote)
                return false;
            ++pos;
        }

        const UInt64 magnitude = integer * static_cast<UInt64>(common::exp10_i64(static_cast<int>(scale)))
            + fraction * static_cast<UInt64>(common::exp10_i64(static_cast<int>(scale - fraction_digits)));
        result = static_cast<NativeType>(negative ? -static_cast<Int64>(magnitude) : static_cast<Int64>(magnitude));
        istr.position() = const_cast<char *>(pos);
        return true;
    }
};

/// Reads `YYYY-MM-DD` at `pos`, which has at least 10 readable bytes.
ALWAYS_INLINE inline bool readCanonicalDate(const char * pos, UInt16 & year, UInt8 & month, UInt8 & day)
{
    if (!isNumericASCII(pos[0]) || !isNumericASCII(pos[1]) || !isNumericASCII(pos[2]) || !isNumericASCII(pos[3]) || pos[4] != '-'
        || !isNumericASCII(pos[5]) || !isNumericASCII(pos[6]) || pos[7] != '-' || !isNumericASCII(pos[8]) || !isNumericASCII(pos[9]))
        return false;
    year = static_cast<UInt16>((pos[0] - '0') * 1000 + (pos[1] - '0') * 100 + (pos[2] - '0') * 10 + (pos[3] - '0'));
    month = static_cast<UInt8>((pos[5] - '0') * 10 + (pos[6] - '0'));
    day = static_cast<UInt8>((pos[8] - '0') * 10 + (pos[9] - '0'));
    return true;
}

/// `Date` as `[quote]YYYY-MM-DD[quote]` within the buffer, when out of range values saturate. Then
/// `SerializationDate::deserializeTextCSV` reads exactly these bytes and computes the same `makeDayNum`, which
/// is called here without the call through `DateLUT.h`. Every other input is left to that function.
struct CSVDateField
{
    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, const ISerialization & serialization)
    {
        const auto & date_serialization = assert_cast<const SerializationDate &>(serialization);
        DayNum value;
        if (tryReadCommonShape(istr, date_serialization.getTimeZone(), value)) [[likely]]
            assert_cast<ColumnUInt16 &>(column).getData().push_back(value);
        else
            date_serialization.SerializationDate::deserializeTextCSV(column, istr, settings);
    }

    static bool tryReadCommonShape(ReadBuffer & istr, const DateLUTImpl & time_zone, DayNum & result)
    {
        if (!istr.hasPendingData())
            return false;

        const char * const end = istr.buffer().end();
        char quote = 0;
        const char * pos = skipOpeningQuote(istr.position(), quote);
        const size_t length = 10 + (quote != 0);
        if (static_cast<size_t>(end - pos) < length)
            return false;

        UInt16 year = 0;
        UInt8 month = 0;
        UInt8 day = 0;
        if (!readCanonicalDate(pos, year, month, day) || (quote && pos[10] != quote))
            return false;

        ExtendedDayNum day_num = time_zone.makeDayNum(static_cast<Int16>(year), month, day);
        convertToDayNum(result, day_num);
        istr.position() = const_cast<char *>(pos + length);
        return true;
    }
};

/// `DateTime` as `[quote]YYYY-MM-DD hh:mm:ss[quote]` of a valid date and time, followed within the buffer by
/// the closing quote or, unquoted, by the field delimiter or the end of the line, when out of range values
/// saturate and the input format is `basic` or `best_effort`. Both read such a value as `makeDateTime` of its
/// fields in the time zone of the serialization. Every other input is left to
/// `SerializationDateTime::deserializeTextCSV`.
struct CSVDateTimeField
{
    static void deserialize(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, const ISerialization & serialization)
    {
        const auto & date_time_serialization = assert_cast<const SerializationDateTime &>(serialization);
        time_t value = 0;
        if (tryReadCommonShape(istr, settings.csv.delimiter, date_time_serialization.getTimeZone(), value)) [[likely]]
            assert_cast<ColumnUInt32 &>(column).getData().push_back(static_cast<UInt32>(value));
        else
            date_time_serialization.SerializationDateTime::deserializeTextCSV(column, istr, settings);
    }

    static bool tryReadCommonShape(ReadBuffer & istr, char delimiter, const DateLUTImpl & time_zone, time_t & result)
    {
        if (!istr.hasPendingData())
            return false;

        const char * const end = istr.buffer().end();
        char quote = 0;
        const char * pos = skipOpeningQuote(istr.position(), quote);
        /// The value and the byte after it.
        if (end - pos < 20)
            return false;

        UInt16 year = 0;
        UInt8 month = 0;
        UInt8 day = 0;
        if (!readCanonicalDate(pos, year, month, day) || pos[10] != ' ' || !isNumericASCII(pos[11]) || !isNumericASCII(pos[12])
            || pos[13] != ':' || !isNumericASCII(pos[14]) || !isNumericASCII(pos[15]) || pos[16] != ':' || !isNumericASCII(pos[17])
            || !isNumericASCII(pos[18]))
            return false;

        const char next = pos[19];
        if (quote ? next != quote : (next != delimiter && next != '\n' && next != '\r'))
            return false;

        const UInt8 hour = static_cast<UInt8>((pos[11] - '0') * 10 + (pos[12] - '0'));
        const UInt8 minute = static_cast<UInt8>((pos[14] - '0') * 10 + (pos[15] - '0'));
        const UInt8 second = static_cast<UInt8>((pos[17] - '0') * 10 + (pos[18] - '0'));
        if (year < 1970 || year > 2105 || month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month) || hour > 23
            || minute > 59 || second > 59)
            return false;

        /// The values outside of `DateTime` are clamped to its range by `readText` of `SerializationDateTime`.
        result = time_zone.makeDateTime(static_cast<Int16>(year), month, day, hour, minute, second);
        if (result < 0 || result > static_cast<time_t>(std::numeric_limits<UInt32>::max()))
            return false;
        istr.position() = const_cast<char *>(pos + 19 + (quote != 0));
        return true;
    }

    static UInt8 daysInMonth(UInt16 year, UInt8 month)
    {
        static constexpr UInt8 days[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
        const bool leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
        return static_cast<UInt8>(days[month - 1] + (month == 2 && leap));
    }
};

}

template <typename Kind, bool skip_whitespaces, bool empty_as_default, bool null_as_default>
bool CSVFormatReader::readTypedField(CSVFormatReader & reader, const FieldParser & parser, IColumn & column)
{
    PeekableReadBuffer & istr = *reader.buf;
    const FormatSettings & settings = reader.format_settings;

    if constexpr (skip_whitespaces)
        skipWhitespacesAndTabs(istr, settings.csv.allow_whitespace_or_tab_as_delimiter);

    if constexpr (empty_as_default)
    {
        if (reader.isEmptyField())
        {
            parser.type->insertDefaultInto(column);
            return false;
        }
    }

    if constexpr (null_as_default)
    {
        /// Only a field that starts with the first character of the null representation can be `NULL`;
        /// `deserializeNullAsDefaultOrNestedTextCSV` checks the rest of it.
        if (!istr.eof() && *istr.position() == settings.csv.null_representation[0])
            return SerializationNullable::deserializeNullAsDefaultOrNestedTextCSV(
                column, istr, settings, parser.serialization, parser.type.get());
    }

    Kind::deserialize(column, istr, settings, *parser.serialization);
    return true;
}

bool CSVFormatReader::readGenericField(CSVFormatReader & reader, const FieldParser & parser, IColumn & column)
{
    static const String unused_column_name;
    return reader.CSVFormatReader::readField(column, parser.type, parser.serialization, false, unused_column_name, parser.column_index);
}

template <typename Kind>
CSVFormatReader::FieldParserFunction CSVFormatReader::selectTypedField(bool skip_whitespaces, bool empty_as_default, bool null_as_default)
{
    static constexpr std::array<FieldParserFunction, 8> functions{
        &readTypedField<Kind, false, false, false>,
        &readTypedField<Kind, false, false, true>,
        &readTypedField<Kind, false, true, false>,
        &readTypedField<Kind, false, true, true>,
        &readTypedField<Kind, true, false, false>,
        &readTypedField<Kind, true, false, true>,
        &readTypedField<Kind, true, true, false>,
        &readTypedField<Kind, true, true, true>,
    };
    return functions[skip_whitespaces * 4 + empty_as_default * 2 + null_as_default];
}

CSVFormatReader::FieldParserFunction CSVFormatReader::chooseTypedField(const ISerialization & serialization, bool skip_whitespaces) const
{
    const bool empty_as_default = format_settings.csv.empty_as_default;
    const bool null_as_default = format_settings.null_as_default;
    const std::type_info & serialization_type = typeid(serialization);

    /// NOLINTBEGIN(bugprone-macro-parentheses): the arguments are types.
#define M(T) \
    if (serialization_type == typeid(SerializationNumber<T>)) \
        return selectTypedField<CSVIntegerField<T>>(skip_whitespaces, empty_as_default, null_as_default);
    M(UInt8) M(UInt16) M(UInt32) M(UInt64) M(Int8) M(Int16) M(Int32) M(Int64)
#undef M

#define M(T) \
    if (serialization_type == typeid(SerializationNumber<T>)) \
        return format_settings.precise_float_parsing \
            ? selectTypedField<CSVFloatField<T, true>>(skip_whitespaces, empty_as_default, null_as_default) \
            : selectTypedField<CSVFloatField<T, false>>(skip_whitespaces, empty_as_default, null_as_default);
    M(Float32) M(Float64)
#undef M

#define M(T) \
    if (serialization_type == typeid(SerializationDecimal<T>)) \
        return selectTypedField<CSVDecimalField<T>>(skip_whitespaces, empty_as_default, null_as_default);
    M(Decimal32) M(Decimal64)
#undef M

    /// The common shapes of `Date` and `DateTime` are read directly only when out of range values saturate.
    const bool saturate = !format_settings.throwOnDateTimeOverflow();
    if (serialization_type == typeid(SerializationDate) && saturate)
        return selectTypedField<CSVDateField>(skip_whitespaces, empty_as_default, null_as_default);
    if (serialization_type == typeid(SerializationDateTime) && saturate
        && format_settings.date_time_input_format != FormatSettings::DateTimeInputFormat::BestEffortUS)
        return selectTypedField<CSVDateTimeField>(skip_whitespaces, empty_as_default, null_as_default);

#define M(S) \
    if (serialization_type == typeid(S)) \
        return selectTypedField<CSVSerializationField<S>>(skip_whitespaces, empty_as_default, null_as_default);
    M(SerializationDate) M(SerializationDate32) M(SerializationDateTime)
    M(SerializationDecimal<Decimal128>)
    M(SerializationString)
#undef M
    /// NOLINTEND(bugprone-macro-parentheses)

    return nullptr;
}

void CSVFormatReader::prepareSpecializedRow(const DataTypes & types, const Serializations & serializations, const ColumnMapping & column_mapping)
{
    field_parsers.clear();
    specialized_row_prepared = true;
    if (!format_settings.csv.specialized_reader || format_settings.csv.allow_variable_number_of_columns)
        return;

    /// The typed parsers repeat `readField` with the settings that matter fixed at compile time.
    /// Under the other settings every column keeps `readField`, called without the virtual call.
    const bool allow_typed = !format_settings.csv.use_default_on_bad_values && format_settings.csv.custom_delimiter.empty()
        && (!format_settings.null_as_default || !format_settings.csv.null_representation.empty());

    field_parsers.reserve(column_mapping.column_indexes_for_input_fields.size());
    for (const auto & column_index : column_mapping.column_indexes_for_input_fields)
    {
        FieldParser & parser = field_parsers.emplace_back();
        if (!column_index)
        {
            parser.skip = true;
            continue;
        }

        parser.column_index = *column_index;
        parser.type = types[*column_index];
        parser.serialization = serializations[*column_index];
        if (allow_typed)
            parser.function = chooseTypedField(*parser.serialization, skip_whitespaces_before_field[*column_index]);
        if (!parser.function)
            parser.function = &readGenericField;
    }

}

void CSVFormatReader::readRowFieldsSpecialized(MutableColumns & columns, VectorWithMemoryTracking<UInt8> & read_columns)
{
    const size_t num_fields = field_parsers.size();
    for (size_t file_column = 0; file_column < num_fields; ++file_column)
    {
        if (file_column != 0)
        {
            /// The common case, the delimiter right after the value, without the call. The whitespace that
            /// `skipFieldDelimiter` skips cannot be the delimiter unless it is not skipped at all.
            if (buf->hasPendingData() && *buf->position() == format_settings.csv.delimiter) [[likely]]
                ++buf->position();
            else
                CSVFormatReader::skipFieldDelimiter();
        }

        const FieldParser & parser = field_parsers[file_column];
        if (parser.skip)
            CSVFormatReader::skipField();
        else
            read_columns[parser.column_index] = parser.function(*this, parser, *columns[parser.column_index]);
    }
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

std::pair<bool, size_t> fileSegmentationEngineCSVImpl(ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t min_rows, size_t max_rows, const FormatSettings & settings)
{
    char * pos = in.position();
    bool quotes = false;
    bool need_more_data = true;
    size_t number_of_rows = 0;

    if (max_rows && (max_rows < min_rows))
        max_rows = min_rows;

    while (loadAtPosition(in, memory, pos) && need_more_data)
    {
        if (quotes)
        {
            pos = find_first_symbols<'"'>(pos, in.buffer().end());
            if (pos > in.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == in.buffer().end())
                continue;
            if (*pos == '"')
            {
                ++pos;
                if (loadAtPosition(in, memory, pos) && *pos == '"')
                    ++pos;
                else
                    quotes = false;
            }
        }
        else
        {
            pos = find_first_symbols<'"', '\r', '\n'>(pos, in.buffer().end());
            if (pos > in.buffer().end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Position in buffer is out of bounds. There must be a bug.");
            if (pos == in.buffer().end())
                continue;

            if (*pos == '"')
            {
                quotes = true;
                ++pos;
                continue;
            }

            if (*pos == '\n')
            {
                ++pos;
                if (loadAtPosition(in, memory, pos) && *pos == '\r')
                    ++pos;
            }
            else if (*pos == '\r')
            {
                ++pos;
                if (settings.csv.allow_cr_end_of_line)
                    continue;
                if (loadAtPosition(in, memory, pos) && *pos == '\n')
                    ++pos;
                else
                    continue;
            }

            ++number_of_rows;
            if ((number_of_rows >= min_rows)
                && ((memory.size() + static_cast<size_t>(pos - in.position()) >= min_bytes) || (number_of_rows == max_rows)))
                need_more_data = false;

        }
    }

    saveUpToPosition(in, memory, pos);
    return {loadAtPosition(in, memory, pos), number_of_rows};
}

void registerFileSegmentationEngineCSV(FormatFactory & factory);
void registerFileSegmentationEngineCSV(FormatFactory & factory)
{
    auto register_func = [&](const String & format_name, bool, bool)
    {
        static constexpr size_t min_rows = 3; /// Make it 3 for header auto detection (first 3 rows must be always in the same segment).
        factory.registerFileSegmentationEngineCreator(format_name, [](const FormatSettings & settings) -> FormatFactory::FileSegmentationEngine
        {
            return [settings] (ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t max_rows)
            {
                return fileSegmentationEngineCSVImpl(in, memory, min_bytes, min_rows, max_rows, settings);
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
            if (!with_names)
                result += fmt::format(", column_names_for_schema_inference={}, try_detect_header={}", settings.column_names_for_schema_inference, settings.csv.try_detect_header);
            return result;
        });
    };

    registerWithNamesAndTypes("CSV", register_func);
}

}
