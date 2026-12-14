#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationTime64.h>

#include <Columns/ColumnVector.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Common/DateLUT.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_PARSE_DATETIME;
extern const int CANNOT_PARSE_NUMBER;
extern const int UNEXPECTED_DATA_AFTER_PARSED_VALUE;
extern const int NOT_IMPLEMENTED;
}

namespace
{

/// 999:59:59, the largest `Time64` value in whole seconds.
constexpr Int128 max_time_seconds = 999 * 3600 + 59 * 60 + 59;

/// An integer token is a number of ticks; an out-of-range value saturates to the `Time64` range
/// or, when `saturate_on_overflow` is false, fails.
template <typename ReturnType>
ReturnType readTime64TicksText(Time64 & x, UInt32 scale, ReadBuffer & istr, bool saturate_on_overflow = true)
{
    Int128 ticks = 0;
    if constexpr (std::is_same_v<ReturnType, void>)
        readIntText128Saturating(ticks, istr);
    else if (!readIntText128Saturating<bool>(ticks, istr))
        return false;
    const Int128 multiplier = DecimalUtils::scaleMultiplier<Time64::NativeType>(scale);
    const Int128 max_ticks = max_time_seconds * multiplier + multiplier - 1;
    if constexpr (!std::is_same_v<ReturnType, void>)
    {
        if (!saturate_on_overflow && (ticks < -max_ticks || ticks > max_ticks))
            return false;
    }
    x = static_cast<Int64>(std::clamp(ticks, -max_ticks, max_ticks));
    return ReturnType(true);
}

}


SerializationTime64::SerializationTime64(UInt32 scale_)
    : SerializationDecimalBase<Time64>(DecimalUtils::max_precision<Time64>, scale_)
{
}

SerializationTime64::SerializationTime64(UInt32 scale_, const DataTypeTime64 & /*time_type*/)
    : SerializationDecimalBase<Time64>(DecimalUtils::max_precision<Time64>, scale_)
{
}


UInt128 SerializationTime64::getHash(UInt32 scale_)
{
    SipHash hash;
    hash.update("Time64");
    hash.update(scale_);
    return hash.get128();
}

void SerializationTime64::serializeText(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & /*settings*/) const
{
    auto value = assert_cast<const ColumnType &>(column).getData()[row_num];
    writeTime64Text(value, scale, ostr);
}

void SerializationTime64::deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    Time64 result = 0;
    readTime64Text(result, scale, istr);
    assert_cast<ColumnType &>(column).getData().push_back(result);

    if (whole && !istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Time64");
}

bool SerializationTime64::tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const
{
    Time64 result = 0;
    if (!tryReadTime64Text(result, scale, istr, DateLUT::instance()) || (whole && !istr.eof()))
        return false;

    assert_cast<ColumnType &>(column).getData().push_back(result);
    return true;
}

void SerializationTime64::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextEscaped(column, istr, settings);
    if (!istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Time64");
}

void SerializationTime64::serializeTextEscaped(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeText(column, row_num, ostr, settings);
}

static inline void readText(
    Time64 & x,
    UInt32 scale,
    ReadBuffer & istr,
    const FormatSettings & /*settings*/,
    const DateLUTImpl & /*time_zone*/,
    const DateLUTImpl & /*utc_time_zone*/)
{
    readTime64Text(x, scale, istr);
}

static inline bool tryReadText(
    Time64 & x,
    UInt32 scale,
    ReadBuffer & istr,
    const FormatSettings & /*settings*/,
    const DateLUTImpl & /*time_zone*/,
    const DateLUTImpl & /*utc_time_zone*/)
{
    return tryReadTime64Text(x, scale, istr);
}

SerializationPtr SerializationTime64::create(UInt32 scale_)
{
    return ISerialization::pooled(getHash(scale_), [=] { return new SerializationTime64(scale_); });
}

SerializationPtr SerializationTime64::create(UInt32 scale_, const DataTypeTime64 & time_type)
{
    return ISerialization::pooled(getHash(scale_), [&] { return new SerializationTime64(scale_, time_type); });
}


bool SerializationTime64::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (!tryReadText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance()) || !istr.eof())
        return false;
    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

void SerializationTime64::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    readText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance());
    assert_cast<ColumnType &>(column).getData().push_back(x);
}

bool SerializationTime64::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (!tryReadText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance()))
        return false;
    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

void SerializationTime64::serializeTextQuoted(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('\'', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('\'', ostr);
}

void SerializationTime64::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (checkChar('\'', istr)) /// Cases: '18:36:48' or '1504193808'
    {
        try
        {
            readText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance());
            assertChar('\'', istr);
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (...)
        {
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time64 value");
        }
    }
    else
    {
        try
        {
            readTime64TicksText<void>(x, scale, istr);
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (...)
        {
            throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Cannot parse Time64 value as number");
        }
    }
    assert_cast<ColumnType &>(column).getData().push_back(x); /// It's important to do this at the end - for exception safety.
}

bool SerializationTime64::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (checkChar('\'', istr)) /// Cases: '18:36:48' or '1504193808'
    {
        if (!tryReadText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance()) || !checkChar('\'', istr))
            return false;
    }
    else
    {
        if (!readTime64TicksText<bool>(x, scale, istr, settings.saturate_time_on_overflow))
            return false;
    }
    assert_cast<ColumnType &>(column).getData().push_back(x); /// It's important to do this at the end - for exception safety.
    return true;
}

void SerializationTime64::serializeTextJSON(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

void SerializationTime64::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (checkChar('"', istr))
    {
        readText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance());
        assertChar('"', istr);
    }
    else
    {
        readTime64TicksText<void>(x, scale, istr);
    }
    assert_cast<ColumnType &>(column).getData().push_back(x);
}

bool SerializationTime64::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;
    if (checkChar('"', istr))
    {
        if (!tryReadText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance()) || !checkChar('"', istr))
            return false;
    }
    else
    {
        if (!readTime64TicksText<bool>(x, scale, istr, settings.saturate_time_on_overflow))
            return false;
    }
    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

void SerializationTime64::serializeTextCSV(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

void SerializationTime64::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;

    if (istr.eof())
        throwReadAfterEOF();

    char maybe_quote = *istr.position();

    if (maybe_quote == '\'' || maybe_quote == '\"')
    {
        ++istr.position();
        readText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance());
        assertChar(maybe_quote, istr);
    }
    else
    {
        String datetime_str;
        readCSVString(datetime_str, istr, settings.csv);
        ReadBufferFromString buf(datetime_str);
        readText(x, scale, buf, settings, DateLUT::instance(), DateLUT::instance());
        if (!buf.eof())
            throw Exception(
                ErrorCodes::UNEXPECTED_DATA_AFTER_PARSED_VALUE,
                "Unexpected data '{}' after parsed Time64 value '{}'",
                String(buf.position(), buf.buffer().end()),
                String(buf.buffer().begin(), buf.position()));
    }

    assert_cast<ColumnType &>(column).getData().push_back(x);
}

bool SerializationTime64::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    Time64 x = 0;

    if (istr.eof())
        return false;

    char maybe_quote = *istr.position();

    if (maybe_quote == '\'' || maybe_quote == '\"')
    {
        ++istr.position();
        if (!tryReadText(x, scale, istr, settings, DateLUT::instance(), DateLUT::instance()) || !checkChar(maybe_quote, istr))
            return false;
    }
    else
    {
        String datetime_str;
        readCSVString(datetime_str, istr, settings.csv);
        ReadBufferFromString buf(datetime_str);
        if (!tryReadText(x, scale, buf, settings, DateLUT::instance(), DateLUT::instance()) || !buf.eof())
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

void SerializationTime64::serializeTextHive(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Type Time64 is not supported by the HiveText output format");
}

}
