#pragma once
#include <DataTypes/Serializations/SerializationWrapper.h>
#include <Common/typeid_cast.h>

#include <typeinfo>

namespace DB
{

/// Serialization wrapper that acts like nested serialization,
/// but adds a passed name to the substream path like the
/// read column was the tuple element with this name.
/// It's used while reading subcolumns of complex types.
/// In particular while reading components of named tuples.
class SerializationNamed final : public SerializationWrapper
{
private:
    String name;
    SubstreamType substream_type;

    SerializationNamed(const SerializationPtr & nested_, const String & name_, SubstreamType substream_type_);

public:
    static UInt128 getHash(const SerializationPtr & nested_, const String & name_, SubstreamType substream_type_);
    static SerializationPtr create(const SerializationPtr & nested_, const String & name_, SubstreamType substream_type_);
    size_t allocatedBytes() const override;
    /// Not for the sizes of arrays: they are cached for all rows when the array is read with `row_ranges`.
    bool supportsRowRanges() const override
    {
        return (substream_type == SubstreamType::TupleElement || substream_type == SubstreamType::NamedNullMap)
            && nested_serialization->supportsRowRanges();
    }

    const String & getElementName() const { return name; }

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

private:
    struct SubcolumnCreator : public ISubcolumnCreator
    {
        const String name;
        SubstreamType substream_type;

        SubcolumnCreator(const String & name_, SubstreamType substream_type_)
            : name(name_), substream_type(substream_type_)
        {
        }

        [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override { return prev; }
        [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr &) const override { return prev; }
        [[nodiscard]] SerializationPtr create(const SerializationPtr & prev, const DataTypePtr &) const override
        {
            return SerializationNamed::create(prev, name, substream_type);
        }
    };

    void addToPath(SubstreamPath & path) const;
};

SerializationPtr removeNamedSerialization(const SerializationPtr & serialization);

[[noreturn]] void throwUnexpectedSerialization(const ISerialization & serialization, const std::type_info & expected);

/// Removes `SerializationNamed` and casts the result to `T`.
/// Throws ILLEGAL_COLUMN if the result is not a `T`, for example if it is a Sparse or Detached wrapper.
template <typename T>
const T & removeNamedSerializationAndCast(const SerializationPtr & serialization)
{
    const ISerialization * nested = serialization.get();
    if (const auto * named = typeid_cast<const SerializationNamed *>(nested))
        nested = named->getNested().get();

    if (const auto * result = dynamic_cast<const T *>(nested))
        return *result;

    throwUnexpectedSerialization(*nested, typeid(T));
}

}
