#pragma once

#include <DataTypes/Serializations/SimpleTextSerialization.h>

namespace DB
{

class SerializationNothing final : public SimpleTextSerialization
{
private:
    [[noreturn]] static void throwNoSerialization();
    SerializationNothing() = default;

public:
    static UInt128 getHash();
    static SerializationPtr create();

    /// Nothing has a single value, so a value takes no bytes.
    void serializeBinary(const Field &, WriteBuffer &, const FormatSettings &) const override;
    void deserializeBinary(Field & field, ReadBuffer &, const FormatSettings &) const override;
    void serializeBinary(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const override;
    void deserializeBinary(IColumn & column, ReadBuffer &, const FormatSettings &) const override;

    void serializeText(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void deserializeText(IColumn &, ReadBuffer &, const FormatSettings &, bool) const override    { throwNoSerialization(); }
    bool tryDeserializeText(IColumn &, ReadBuffer &, const FormatSettings &, bool) const override    { throwNoSerialization(); }

    /// These methods read and write zero bytes just to allow to figure out size of column.
    void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const override;
    void deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const override;
};

}
