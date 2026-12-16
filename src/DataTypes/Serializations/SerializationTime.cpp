#include <DataTypes/Serializations/SerializationDateTime.h>

#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeTime.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Common/DateLUT.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
extern const int UNEXPECTED_DATA_AFTER_PARSED_VALUE;
extern const int NOT_IMPLEMENTED;
}

namespace
{

/// 999:59:59, the largest `Time` value.
constexpr Int128 max_time_seconds = 999 * 3600 + 59 * 60 + 59;

/// An integer token is a number of seconds; an out-of-range value saturates to the `Time` range
/// or, when `settings` disable FormatSettings::saturate_time_on_overflow, fails.
template <typename ReturnType>
ReturnType readTimeSecondsText(time_t & x, ReadBuffer & istr, const FormatSettings * settings = nullptr)
{
    Int128 seconds = 0;
    if constexpr (std::is_same_v<ReturnType, void>)
        readIntText128Saturating(seconds, istr);
    else
    {
        if (!readIntText128Saturating<bool>(seconds, istr))
            return false;
        if (settings && !settings->saturate_time_on_overflow && (seconds < -max_time_seconds || seconds > max_time_seconds))
        {
            if (settings->time_overflow_refused)
                *settings->time_overflow_refused = true;
            return false;
        }
    }
    x = static_cast<time_t>(std::clamp(seconds, -max_time_seconds, max_time_seconds));
    return ReturnType(true);
}

}

inline void readTimeText(
    time_t & x,
    ReadBuffer & istr,
    const FormatSettings & /*settings*/,
    const DateLUTImpl & time_zone,
    const DateLUTImpl & /*utc_time_zone*/)
{
    readTimeTextImpl<>(x, istr, time_zone);

    x = std::max<time_t>(0, x);
}

inline bool tryReadTimeText(
    time_t & x,
    ReadBuffer & istr,
    const FormatSettings & /*settings*/,
    const DateLUTImpl & time_zone,
    const DateLUTImpl & /*utc_time_zone*/)
{
    bool res = false;
    res = tryReadTimeText(x, istr, time_zone);

    x = std::max<time_t>(0, x);
    return res;
}

SerializationTime::SerializationTime(const DataTypeTime & /*time_type*/)
{
}

void SerializationTime::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & /*settings*/) const
{
    auto value = assert_cast<const ColumnType &>(column).getData()[row_num];
    writeTimeText(value, ostr);
}

void SerializationTime::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextEscaped(column, istr, settings);
    if (!istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Time");
}

bool SerializationTime::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & /*settings*/) const
{
    time_t x = 0;
    if (!tryReadTimeText(x, istr) || !istr.eof())
        return false;
    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
    return true;
}

void SerializationTime::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeText(column, row_num, ostr, settings);
}

void SerializationTime::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & /*settings*/) const
{
    time_t x = 0;
    readTimeText(x, istr);
    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
}

bool SerializationTime::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & /*settings*/) const
{
    time_t x = 0;
    if (!tryReadTimeText(x, istr))
        return false;
    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
    return true;
}

void SerializationTime::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('\'', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('\'', ostr);
}

void SerializationTime::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & /*settings*/) const
{
    time_t x = 0;
    if (checkChar('\'', istr)) /// Cases: '18:36:48' or '493808'
    {
        readTimeText(x, istr);
        assertChar('\'', istr);
    }
    else /// Just 493808 or 0493808
    {
        readTimeSecondsText<void>(x, istr);
    }
    /// It's important to do this at the end - for exception safety.
    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
}

bool SerializationTime::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    time_t x = 0;
    if (checkChar('\'', istr)) /// Cases: '18:36:48' or '123808'
    {
        if (!tryReadTimeText(x, istr) || !checkChar('\'', istr))
            return false;
    }
    else
    {
        if (!readTimeSecondsText<bool>(x, istr, &settings))
            return false;
    }

    /// It's important to do this at the end - for exception safety.
    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
    return true;
}

void SerializationTime::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

void SerializationTime::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & /*settings*/) const
{
    time_t x = 0;
    if (checkChar('"', istr))
    {
        readTimeText(x, istr);
        assertChar('"', istr);
    }
    else
    {
        readTimeSecondsText<void>(x, istr);
    }

    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
}

bool SerializationTime::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    time_t x = 0;
    if (checkChar('"', istr))
    {
        if (!tryReadTimeText(x, istr) || !checkChar('"', istr))
            return false;
    }
    else
    {
        if (!readTimeSecondsText<bool>(x, istr, &settings))
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
    return true;
}

void SerializationTime::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

void SerializationTime::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    time_t x = 0;

    if (istr.eof())
        throwReadAfterEOF();

    char maybe_quote = *istr.position();

    if (maybe_quote == '\'' || maybe_quote == '"')
    {
        ++istr.position();
        readTimeText(x, istr);
        assertChar(maybe_quote, istr);
    }
    else
    {
        String time_str;
        readCSVString(time_str, istr, settings.csv);
        ReadBufferFromString buf(time_str);
        readTimeText(x, buf);
        if (!buf.eof())
                throw Exception(
                    ErrorCodes::UNEXPECTED_DATA_AFTER_PARSED_VALUE,
                    "Unexpected data '{}' after parsed Time value '{}'",
                    String(buf.position(), buf.buffer().end()),
                    String(buf.buffer().begin(), buf.position()));
    }

    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
}

bool SerializationTime::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    time_t x = 0;

    if (istr.eof())
        return false;

    char maybe_quote = *istr.position();

    if (maybe_quote == '\'' || maybe_quote == '"')
    {
        ++istr.position();
        if (!tryReadTimeText(x, istr) || !checkChar(maybe_quote, istr))
            return false;
    }
    else
    {
        String time_str;
        readCSVString(time_str, istr, settings.csv);
        ReadBufferFromString buf(time_str);
        if (!tryReadTimeText(x, buf) || !buf.eof())
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(static_cast<Int32>(x));
    return true;
}

void SerializationTime::serializeTextHive(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Type Time is not supported by the HiveText output format");
}

}
