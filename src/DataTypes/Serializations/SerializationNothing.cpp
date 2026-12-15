#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationNothing.h>
#include <Columns/ColumnNothing.h>
#include <Common/Exception.h>
#include <Core/Field.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>

namespace DB
{

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

UInt128 SerializationNothing::getHash()
{
    SipHash hash;
    hash.update("Nothing");
    return hash.get128();
}

SerializationPtr SerializationNothing::create()
{
    return ISerialization::pooled(getHash(), [] { return new SerializationNothing(); });
}

void SerializationNothing::throwNoSerialization()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Serialization is not implemented for type Nothing");
}

void SerializationNothing::serializeBinary(const Field &, WriteBuffer &, const FormatSettings &) const
{
}

void SerializationNothing::deserializeBinary(Field & field, ReadBuffer &, const FormatSettings &) const
{
    field = Null();
}

void SerializationNothing::serializeBinary(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const
{
}

void SerializationNothing::deserializeBinary(IColumn & column, ReadBuffer &, const FormatSettings &) const
{
    column.insertDefault();
}

void SerializationNothing::serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const
{
    size_t size = column.size();

    if (limit == 0 || offset + limit > size)
        limit = size - offset;

    for (size_t i = 0; i < limit; ++i)
        ostr.write('0');
}

void SerializationNothing::deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double /*avg_value_size_hint*/) const
{
    typeid_cast<ColumnNothing &>(column).addSize(istr.tryIgnore(limit));
}

}
