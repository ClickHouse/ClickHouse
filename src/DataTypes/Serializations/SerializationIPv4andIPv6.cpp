#include <Common/SipHash.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/Serializations/SerializationIPv4andIPv6.h>
#include <IO/WriteHelpers.h>

namespace DB
{

template <typename IPv>
void SerializationIP<IPv>::serializeText(const DB::IColumn & column, size_t row_num, DB::WriteBuffer & ostr, const DB::FormatSettings &) const
{
    writeText(assert_cast<const ColumnVector<IPv> &>(column).getData()[row_num], ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeText(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings, bool whole) const
{
    IPv x;
    readText(x, istr);

    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);

    if (whole && !istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, {TypeName<IPv>.data(), TypeName<IPv>.size()});
}

template <typename IPv>
bool SerializationIP<IPv>::tryDeserializeText(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &, bool whole) const
{
    IPv x;
    if (!tryReadText(x, istr) || (whole && !istr.eof()))
        return false;

    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);
    return true;
}

template <typename IPv>
void SerializationIP<IPv>::serializeTextQuoted(const DB::IColumn & column, size_t row_num, DB::WriteBuffer & ostr, const DB::FormatSettings & settings) const
{
    writeChar('\'', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('\'', ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeTextQuoted(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv x;
    assertChar('\'', istr);
    readText(x, istr);
    assertChar('\'', istr);
    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);    /// It's important to do this at the end - for exception safety.
}

template <typename IPv>
bool SerializationIP<IPv>::tryDeserializeTextQuoted(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv x;
    if (!checkChar('\'', istr) || !tryReadText(x, istr) || !checkChar('\'', istr))
        return false;
    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);
    return true;
}

template <typename IPv>
void SerializationIP<IPv>::serializeTextJSON(const DB::IColumn & column, size_t row_num, DB::WriteBuffer & ostr, const DB::FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeTextJSON(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    IPv x;
    assertChar('"', istr);
    readText(x, istr);
    /// this code looks weird, but we want to throw specific exception to match original behavior...
    if (istr.eof())
        assertChar('"', istr);
    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);
    if (*istr.position() != '"')
        throwUnexpectedDataAfterParsedValue(column, istr, settings, {TypeName<IPv>.data(), TypeName<IPv>.size()});
    istr.ignore();
}

template <typename IPv>
bool SerializationIP<IPv>::tryDeserializeTextJSON(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv x;
    if (!checkChar('"', istr) || !tryReadText(x, istr) || !checkChar('"', istr))
        return false;

    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);
    return true;
}

template <typename IPv>
void SerializationIP<IPv>::serializeTextCSV(const DB::IColumn & column, size_t row_num, DB::WriteBuffer & ostr, const DB::FormatSettings & settings) const
{
    writeChar('"', ostr);
    serializeText(column, row_num, ostr, settings);
    writeChar('"', ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeTextCSV(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv value;
    readCSV(value, istr);

    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(value);
}

template <typename IPv>
bool SerializationIP<IPv>::tryDeserializeTextCSV(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv value;
    if (!tryReadCSV(value, istr))
        return false;

    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(value);
    return true;
}

template <typename IPv>
void SerializationIP<IPv>::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const
{
    IPv x = field.safeGet<IPv>();
    if constexpr (std::is_same_v<IPv, IPv6>)
        writeBinary(x, ostr);
    else
        writeBinaryLittleEndian(x, ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeBinary(DB::Field & field, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv x;
    if constexpr (std::is_same_v<IPv, IPv6>)
        readBinary(x, istr);
    else
        readBinaryLittleEndian(x, istr);
    field = NearestFieldType<IPv>(x);
}

template <typename IPv>
void SerializationIP<IPv>::serializeBinary(const DB::IColumn & column, size_t row_num, DB::WriteBuffer & ostr, const DB::FormatSettings &) const
{
    if constexpr (std::is_same_v<IPv, IPv6>)
        writeBinary(assert_cast<const ColumnVector<IPv> &>(column).getData()[row_num], ostr);
    else
        writeBinaryLittleEndian(assert_cast<const ColumnVector<IPv> &>(column).getData()[row_num], ostr);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeBinary(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings &) const
{
    IPv x;
    if constexpr (std::is_same_v<IPv, IPv6>)
        readBinary(x.toUnderType(), istr);
    else
        readBinaryLittleEndian(x, istr);
    assert_cast<ColumnVector<IPv> &>(column).getData().push_back(x);
}

template <typename IPv>
void SerializationIP<IPv>::serializeBinaryBulk(const DB::IColumn & column, DB::WriteBuffer & ostr, size_t offset, size_t limit) const
{
    typename ColumnVector<IPv>::ContainerView x = typeid_cast<const ColumnVector<IPv> &>(column).getData();

    size_t size = x.size();

    if (limit == 0 || offset + limit > size)
        limit = size - offset;

    if (limit == 0)
        return;

    if constexpr (std::endian::native == std::endian::big && std::is_same_v<IPv, IPv4>)
        for (size_t i = offset; i < offset + limit; ++i)
            writeBinaryLittleEndian(x[i], ostr);
    else
        ostr.write(reinterpret_cast<const char *>(&x[offset]), sizeof(IPv) * limit);
}

template <typename IPv>
void SerializationIP<IPv>::deserializeBinaryBulk(DB::IColumn & column, DB::ReadBuffer & istr, size_t limit, double) const
{
    typename ColumnVector<IPv>::Container & x = typeid_cast<ColumnVector<IPv> &>(column).getData();
    size_t initial_size = x.size();
    x.resize(initial_size + limit);
    size_t size = istr.readBigWithPadding(
        reinterpret_cast<char*>(&x[initial_size]), sizeof(IPv) * limit, (x.capacity() - x.size()) * sizeof(IPv) + x.pad_right);
    x.resize(initial_size + size / sizeof(IPv));

    if constexpr (std::endian::native == std::endian::big && std::is_same_v<IPv, IPv4>)
        for (size_t i = initial_size; i < x.size(); ++i)
            transformEndianness<std::endian::big, std::endian::little>(x[i]);
}

template <typename IPv>
UInt128 SerializationIP<IPv>::getHash()
{
    SipHash hash;
    hash.update(TypeName<IPv>);
    return hash.get128();
}

template <typename IPv>
SerializationPtr SerializationIP<IPv>::create()
{
    return ISerialization::pooled(getHash(), [] { return new SerializationIP<IPv>(); });
}

template class SerializationIP<IPv4>;
template class SerializationIP<IPv6>;

}
