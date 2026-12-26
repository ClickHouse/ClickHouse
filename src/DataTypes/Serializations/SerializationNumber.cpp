#include <Common/SipHash.h>
#include <IO/writeJSONNumber.h>
#include <DataTypes/Serializations/SerializationNumber.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnVector.h>
#include <Core/Field.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/NaNUtils.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{

/// Whether the text starts with `inf` or `infinity` (any case, optional sign). When it cannot be seen, assume it does.
bool startsWithInfinity(ReadBuffer & istr)
{
    if (istr.eof())
        return false;

    const char * pos = istr.position();
    if (*pos == '-' || *pos == '+')
    {
        if (istr.available() < 2)
            return true;
        ++pos;
    }
    return *pos == 'i' || *pos == 'I';
}

/// Text deserialization of a number, choosing the precise or fast float parser per the setting.
/// Non-float types ignore the flag and use the generic reader.
template <typename T>
void deserializeNumberText(T & x, ReadBuffer & istr, const FormatSettings & settings)
{
    if constexpr (is_floating_point<T>)
    {
        bool reject_overflow = false;
        if constexpr (sizeof(T) < sizeof(Float64))
            reject_overflow = settings.reject_narrow_float_overflow && !startsWithInfinity(istr);

        if (settings.precise_float_parsing)
            readFloatTextPrecise(x, istr);
        else
            readFloatImpreciseForCompatibility(x, istr);

        if (reject_overflow && !isFinite(x) && !isNaN(x))
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Number is too big to place in {}", TypeName<T>);
    }
    else
        readText(x, istr);
}

template <typename T>
bool tryDeserializeNumberText(T & x, ReadBuffer & istr, const FormatSettings & settings)
{
    if constexpr (is_floating_point<T>)
    {
        bool reject_overflow = false;
        if constexpr (sizeof(T) < sizeof(Float64))
            reject_overflow = settings.reject_narrow_float_overflow && !startsWithInfinity(istr);

        const bool parsed = settings.precise_float_parsing ? tryReadFloatTextPrecise(x, istr) : tryReadFloatImpreciseForCompatibility(x, istr);
        if (parsed && reject_overflow && !isFinite(x) && !isNaN(x))
            return false;
        return parsed;
    }
    else
        return tryReadText(x, istr);
}

template <typename T>
void serializeNumberText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings)
{
    auto x = assert_cast<const ColumnVector<T> &>(column).getData()[row_num];
    if constexpr (is_floating_point<T>)
        writeFloatText(x, ostr, settings, settings.always_write_decimal_point_in_float_and_decimal);
    else
        writeText(x, ostr);
}

/// CSV number field: the value may be wrapped in optional quotes (mirrors readCSVSimple).
template <typename T>
void deserializeNumberCSV(T & x, ReadBuffer & istr, const FormatSettings & settings)
{
    if (istr.eof()) [[unlikely]]
        throwReadAfterEOF();

    const char maybe_quote = *istr.position();
    if (maybe_quote == '\'' || maybe_quote == '\"')
        ++istr.position();

    deserializeNumberText(x, istr, settings);

    if (maybe_quote == '\'' || maybe_quote == '\"')
        assertChar(maybe_quote, istr);
}

template <typename T>
bool tryDeserializeNumberCSV(T & x, ReadBuffer & istr, const FormatSettings & settings)
{
    if (istr.eof()) [[unlikely]]
        return false;

    const char maybe_quote = *istr.position();
    if (maybe_quote == '\'' || maybe_quote == '\"')
        ++istr.position();

    if (!tryDeserializeNumberText(x, istr, settings))
        return false;

    if ((maybe_quote == '\'' || maybe_quote == '\"') && !checkChar(maybe_quote, istr))
        return false;

    return true;
}

}

template <typename T>
void SerializationNumber<T>::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    /// Hive has no numeric type covering the 128-bit and 256-bit integer domains: its widest integer
    /// is `BIGINT` (64-bit), and even `DECIMAL` with its maximum precision of 38 cannot hold the whole
    /// `Int128` range, so no Hive schema could read such values back.
    if constexpr (is_big_int_v<T>)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Type {} is not supported by the HiveText output format", TypeName<T>);
    }
    else
    {
        const auto x = assert_cast<const ColumnVector<T> &>(column).getData()[row_num];

        if constexpr (is_floating_point<T>)
        {
            /// Apache Hive's `LazySimpleSerDe` reads `FLOAT`/`DOUBLE` with Java's parser, which spells the
            /// non-finite values as `NaN`, `Infinity`, and `-Infinity`. ClickHouse's default `nan`/`inf`/`-inf`
            /// tokens are read back by Hive as null, so we emit the Java spellings to round-trip these values.
            if (isNaN(x))
            {
                writeString(std::string_view("NaN"), ostr);
                return;
            }
            if (!isFinite(x))
            {
                writeString(signBit(x) ? std::string_view("-Infinity") : std::string_view("Infinity"), ostr);
                return;
            }
        }

        writeText(x, ostr);
    }
}

template <typename T>
void SerializationNumber<T>::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeNumberText<T>(column, row_num, ostr, settings);
}

template <typename T>
void SerializationNumber<T>::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeNumberText<T>(column, row_num, ostr, settings);
}

template <typename T>
void SerializationNumber<T>::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeNumberText<T>(column, row_num, ostr, settings);
}

template <typename T>
void SerializationNumber<T>::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeNumberText<T>(column, row_num, ostr, settings);
}

template <typename T>
void SerializationNumber<T>::deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    T x{};

    if constexpr (is_integer<T> && is_arithmetic_v<T>)
    {
        if (settings.check_integer_text_overflow)
            readIntTextUnsafe<T, void, ReadIntTextCheckOverflow::CHECK_OVERFLOW>(x, istr);
        else
            readIntTextUnsafe(x, istr);
    }
    else
        deserializeNumberText(x, istr, settings);

    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);

    if (whole && !istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Number");
}

template <typename T>
bool SerializationNumber<T>::tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    T x{};

    bool parsed = false;
    if constexpr (is_integer<T> && is_arithmetic_v<T> && is_big_int_v<T>)
        parsed = settings.check_integer_text_overflow
            ? readIntTextUnsafe<T, bool, ReadIntTextCheckOverflow::CHECK_OVERFLOW>(x, istr)
            : tryDeserializeNumberText(x, istr, settings);
    else
        parsed = tryDeserializeNumberText(x, istr, settings);

    if (!parsed || (whole && !istr.eof()))
        return false;

    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
    return true;
}

template <typename T>
void SerializationNumber<T>::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto x = assert_cast<const ColumnVector<T> &>(column).getData()[row_num];
    writeJSONNumber(x, ostr, settings);
}

template <typename T, typename ReturnType>
ReturnType deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    bool has_quote = false;
    if (!istr.eof() && *istr.position() == '"')        /// We understand the number both in quotes and without.
    {
        has_quote = true;
        ++istr.position();
    }

    T x{};

    /// null
    if (!has_quote && !istr.eof() && *istr.position() == 'n')
    {
        ++istr.position();
        if constexpr (throw_exception)
            assertString("ull", istr);
        else if (!checkString("ull", istr))
            return ReturnType(false);

        /// With `input_format_null_as_default = 0`, null must not be silently replaced by a number.
        if (!settings.null_as_default)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
                    "Cannot insert NULL value into a column of type '{}'. You can enable 'input_format_null_as_default' "
                    "to insert the default value instead", TypeName<T>);
            else
                return ReturnType(false);
        }

        x = NaNOrZero<T>();
    }
    else
    {
        static constexpr bool is_uint8 = std::is_same_v<T, UInt8>;
        static constexpr bool is_int8 = std::is_same_v<T, Int8>;

        if (settings.json.read_bools_as_numbers || is_uint8 || is_int8)
        {
            // extra conditions to parse true/false strings into 1/0
            if (istr.eof())
            {
                if constexpr (throw_exception)
                    throwReadAfterEOF();
                else
                    return false;
            }

            if (*istr.position() == 't' || *istr.position() == 'f')
            {
                bool tmp = false;
                if constexpr (throw_exception)
                    readBoolTextWord(tmp, istr);
                else if (!readBoolTextWord<bool>(tmp, istr))
                    return ReturnType(false);

                x = tmp;
            }
            else
            {
                if constexpr (throw_exception)
                    deserializeNumberText(x, istr, settings);
                else if (!tryDeserializeNumberText(x, istr, settings))
                    return ReturnType(false);
            }
        }
        else
        {
            if constexpr (throw_exception)
                deserializeNumberText(x, istr, settings);
            else if (!tryDeserializeNumberText(x, istr, settings))
                return ReturnType(false);
        }

        if (has_quote)
        {
            if constexpr (throw_exception)
                assertChar('"', istr);
            else if (!checkChar('"', istr))
                return ReturnType(false);
        }
    }

    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
    return ReturnType(true);
}

template <typename T>
void SerializationNumber<T>::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextJSONImpl<T, void>(column, istr, settings);
}

template <typename T>
bool SerializationNumber<T>::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return deserializeTextJSONImpl<T, bool>(column, istr, settings);
}

template <typename T>
void SerializationNumber<T>::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    FieldType x;
    if constexpr (is_floating_point<T>)
        deserializeNumberCSV(x, istr, settings);
    else
        readCSV(x, istr);
    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
}

template <typename T>
bool SerializationNumber<T>::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    FieldType x;
    if constexpr (is_floating_point<T>)
    {
        if (!tryDeserializeNumberCSV(x, istr, settings))
            return false;
    }
    else if (!tryReadCSV(x, istr))
        return false;
    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
    return true;
}

template <typename T>
void SerializationNumber<T>::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const
{
    /// ColumnVector<T>::ValueType is a narrower type. For example, UInt8, when the Field type is UInt64
    typename ColumnVector<T>::ValueType x = static_cast<typename ColumnVector<T>::ValueType>(field.safeGet<FieldType>());
    writeBinaryLittleEndian(x, ostr);
}

template <typename T>
void SerializationNumber<T>::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings &) const
{
    typename ColumnVector<T>::ValueType x;
    readBinaryLittleEndian(x, istr);
    field = NearestFieldType<FieldType>(x);
}

template <typename T>
void SerializationNumber<T>::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeBinaryLittleEndian(assert_cast<const ColumnVector<T> &>(column).getData()[row_num], ostr);
}

template <typename T>
void SerializationNumber<T>::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    writeBinaryLittleEndian(assert_cast<const ColumnVector<T> &>(column).getData()[row_num], ostr);
}

template <typename T>
void SerializationNumber<T>::serializeBinaryRange(const IColumn & column, size_t begin, size_t end, WriteBuffer & ostr, const FormatSettings &) const
{
    if (begin == end)
        return;
    serializeBinaryBulk(assert_cast<const ColumnVector<T> &>(column).getData(), ostr, begin, end - begin);
}

template <typename T>
bool SerializationNumber<T>::hasFastSerializeBinaryRange() const
{
    return true;
}

template <typename T>
void SerializationNumber<T>::deserializeBinary(T & value, std::string_view & input, const FormatSettings &) const
{
    if (input.size() < sizeof(T))
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read a value of {} bytes, only {} bytes are left", sizeof(T), input.size());

    memcpy(&value, input.data(), sizeof(T));
    transformEndianness<std::endian::little>(value);
    input.remove_prefix(sizeof(T));
}

template <typename T>
void SerializationNumber<T>::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    typename ColumnVector<T>::ValueType x;
    readBinaryLittleEndian(x, istr);
    assert_cast<ColumnVector<T> &>(column).getData().push_back(x);
}

template <typename T>
void SerializationNumber<T>::serializeBinaryBulk(PaddedSpan<const T> x, WriteBuffer & ostr, size_t offset, size_t limit)
{
    if (const size_t size = x.size(); limit == 0 || offset + limit > size)
        limit = size - offset;

    if (limit == 0)
        return;

    if constexpr (std::endian::native == std::endian::big && sizeof(T) >= 2)
        for (size_t i = offset; i < offset + limit; ++i)
            writeBinaryLittleEndian(x[i], ostr);
    else
        ostr.write(reinterpret_cast<const char *>(&x[offset]), sizeof(T) * limit);
}

template <typename T>
void SerializationNumber<T>::serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const
{
    serializeBinaryBulk(typeid_cast<const ColumnVector<T> &>(column).getData(), ostr, offset, limit);
}

template <typename T>
void SerializationNumber<T>::deserializeBinaryBulk(PaddedPODArray<T> & x, ReadBuffer & istr, size_t limit)
{
    const size_t initial_size = x.size();
    x.resize(initial_size + limit);
    const size_t size = istr.readBigWithPadding(
        reinterpret_cast<char*>(&x[initial_size]), sizeof(T) * limit, (x.capacity() - x.size()) * sizeof(T) + x.pad_right);
    x.resize(initial_size + size / sizeof(T));

    if constexpr (std::endian::native == std::endian::big && sizeof(T) >= 2)
        for (size_t i = initial_size; i < x.size(); ++i)
            transformEndianness<std::endian::big, std::endian::little>(x[i]);
}

template <typename T>
void SerializationNumber<T>::deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double /*avg_value_size_hint*/) const
{
    deserializeBinaryBulk(typeid_cast<ColumnVector<T> &>(column).getData(), istr, limit);
}

template <typename T>
UInt128 SerializationNumber<T>::getHash()
{
    SipHash hash;
    hash.update(TypeName<T>);
    return hash.get128();
}

template <typename T>
SerializationPtr SerializationNumber<T>::create()
{
    return ISerialization::pooled(getHash(), [] { return new SerializationNumber<T>(); });
}

template class SerializationNumber<UInt8>;
template class SerializationNumber<UInt16>;
template class SerializationNumber<UInt32>;
template class SerializationNumber<UInt64>;
template class SerializationNumber<UInt128>;
template class SerializationNumber<UInt256>;
template class SerializationNumber<UInt512>;
template class SerializationNumber<Int8>;
template class SerializationNumber<Int16>;
template class SerializationNumber<Int32>;
template class SerializationNumber<Int64>;
template class SerializationNumber<Int128>;
template class SerializationNumber<Int256>;
template class SerializationNumber<Int512>;
template class SerializationNumber<BFloat16>;
template class SerializationNumber<Float32>;
template class SerializationNumber<Float64>;

}
