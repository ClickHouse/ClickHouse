#pragma once

#include <base/TypeName.h>
#include <DataTypes/Serializations/SimpleTextSerialization.h>
#include <Columns/ColumnDecimal.h>

namespace DB
{

template <typename T>
class SerializationDecimalBase : public SimpleTextSerialization
{
protected:
    const UInt32 precision;
    const UInt32 scale;

public:
    using FieldType = T;
    using ColumnType = ColumnDecimal<T>;

    SerializationDecimalBase(UInt32 precision_, UInt32 scale_)
        : precision(precision_), scale(scale_) {}

    static UInt128 getHash(UInt32 precision_, UInt32 scale_);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const final;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const final;
    void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const final;

    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings &) const final;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const final;
    void deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const final;
    bool supportsRowRanges() const override { return true; }
};

extern template class SerializationDecimalBase<Decimal32>;
extern template class SerializationDecimalBase<Decimal64>;
extern template class SerializationDecimalBase<Decimal128>;
extern template class SerializationDecimalBase<Decimal256>;
extern template class SerializationDecimalBase<Decimal512>;
extern template class SerializationDecimalBase<DateTime64>;

}
