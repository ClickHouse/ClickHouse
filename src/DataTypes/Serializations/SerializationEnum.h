#pragma once

#include <memory>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/EnumValues.h>
#include <DataTypes/DataTypeEnum.h>
#include <IO/readIntText.h>

namespace DB
{

template <typename Type>
class SerializationEnum final : public SerializationNumber<Type>
{
private:
    using typename SerializationNumber<Type>::FieldType;
    using typename SerializationNumber<Type>::ColumnType;
    using Values = typename EnumValues<Type>::Values;

    // SerializationEnum can be constructed in two ways:
    /// - Make a copy of the Enum name-to-type mapping.
    /// - Only store a reference to an existing mapping. This is faster if the Enum has a lot of different values or if SerializationEnum is
    ///   constructed very frequently. Make sure that the pointed-to mapping has a longer lifespan than SerializationEnum!

    explicit SerializationEnum(const Values & values_)
        : own_enum_values(values_), ref_enum_values(own_enum_values.value())
    {
    }

    explicit SerializationEnum(const boost::intrusive_ptr<const DataTypeEnum<Type>> & enum_type)
        : own_enum_type(enum_type), ref_enum_values(*enum_type)
    {
    }

public:
    static UInt128 getHash(const Values & values);

    static SerializationPtr create(const boost::intrusive_ptr<const DataTypeEnum<Type>> & enum_type);
    static SerializationPtr create(const Values & values_);

    [[nodiscard]] size_t allocatedBytes() const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    /// Hive has no Enum type, so the HiveText output format does not support it (throws NOT_IMPLEMENTED).
    void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    FieldType readValue(ReadBuffer & istr) const
    {
        FieldType x;
        readIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(x, istr);
        /// Validate that value exists (throws if not found)
        (void)ref_enum_values.getNameForValue(x);
        return x;
    }

    bool tryReadValue(ReadBuffer & istr, FieldType & x) const
    {
       return tryReadText(x, istr) && ref_enum_values.hasValue(x);
    }

    std::optional<EnumValues<Type>> own_enum_values;
    boost::intrusive_ptr<const DataTypeEnum<Type>> own_enum_type;
    const EnumValues<Type> & ref_enum_values;
};

}
