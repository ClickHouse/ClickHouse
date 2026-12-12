#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <Common/Exception.h>
#include <base/demangle.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
}

SerializationNamed::SerializationNamed(
    const SerializationPtr & nested_,
    const String & name_,
    SubstreamType substream_type_)
    : SerializationWrapper(nested_)
    , name(name_)
    , substream_type(substream_type_)
{
    if (!ISerialization::Substream::named_types.contains(substream_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "SerializationNamed doesn't support substream type {}", substream_type);
}

UInt128 SerializationNamed::getHash(const SerializationPtr & nested_, const String & name_, SubstreamType substream_type_)
{
    SipHash hash;
    hash.update("Named");
    hash.update(nested_->getHash());
    hash.update(name_.size());
    hash.update(name_);
    hash.update(static_cast<int>(substream_type_));
    return hash.get128();
}

SerializationPtr SerializationNamed::create(const SerializationPtr & nested_, const String & name_, SubstreamType substream_type_)
{
    if (!nested_->supportsPooling())
        return std::shared_ptr<ISerialization>(new SerializationNamed(nested_, name_, substream_type_));
    return ISerialization::pooled(getHash(nested_, name_, substream_type_), [&] { return new SerializationNamed(nested_, name_, substream_type_); });
}

void SerializationNamed::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    addToPath(settings.path);
    settings.path.back().data = data;
    settings.path.back().creator = std::make_shared<SubcolumnCreator>(name, substream_type);

    nested_serialization->enumerateStreams(settings, callback, data);
    settings.path.pop_back();
}

void SerializationNamed::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    addToPath(settings.path);
    nested_serialization->serializeBinaryBulkStatePrefix(column, settings, state);
    settings.path.pop_back();
}

void SerializationNamed::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    addToPath(settings.path);
    nested_serialization->serializeBinaryBulkStateSuffix(settings, state);
    settings.path.pop_back();
}

void SerializationNamed::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    addToPath(settings.path);
    nested_serialization->deserializeBinaryBulkStatePrefix(settings, state, cache);
    settings.path.pop_back();
}

void SerializationNamed::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    addToPath(settings.path);
    nested_serialization->serializeBinaryBulkWithMultipleStreams(column, offset, limit, settings, state);
    settings.path.pop_back();
}

void SerializationNamed::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    addToPath(settings.path);
    nested_serialization->deserializeBinaryBulkWithMultipleStreams(column, limit, settings, state, cache);
    settings.path.pop_back();
}

void SerializationNamed::addToPath(SubstreamPath & path) const
{
    path.push_back(substream_type);
    path.back().name_of_substream = name;
}

size_t SerializationNamed::allocatedBytes() const
{
    return sizeof(*this) + name.capacity();
}

SerializationPtr removeNamedSerialization(const SerializationPtr & serialization)
{
    if (const auto * named = typeid_cast<const SerializationNamed *>(serialization.get()))
        return named->getNested();
    return serialization;
}

void throwUnexpectedSerialization(const ISerialization & serialization, const std::type_info & expected)
{
    throw Exception(
        ErrorCodes::ILLEGAL_COLUMN,
        "Unexpected serialization {}, expected {}",
        demangle(typeid(serialization).name()),
        demangle(expected.name()));
}

}
