
#include <DataTypes/Serializations/SerializationDateTime.h>

namespace DB
{

class DataTypeTime;

}


class SipHash;


namespace DB
{

String DataTypeTime::doGetName() const
{
    return "Time";
}

void DataTypeTime::updateHashImpl(SipHash & /*hash*/) const
{
    // Time type has no additional parameters to hash
}

bool DataTypeTime::equals(const IDataType & rhs) const
{
    return typeidEquals(typeid(rhs), typeid(*this));
}

SerializationPtr DataTypeTime::doGetSerialization(const SerializationInfoSettings &) const
{
    return SerializationTime::create(*this);
}

const DateLUTImpl & DataTypeTime::getTimeZone() const
{
    return DateLUT::instance();
}

}
