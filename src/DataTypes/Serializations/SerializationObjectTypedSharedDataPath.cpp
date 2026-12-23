#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationObjectTypedSharedDataPath.h>
#include <Common/SipHash.h>
#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

SerializationObjectTypedSharedDataPath::SerializationObjectTypedSharedDataPath(
    const SerializationPtr & nested_,
    const SerializationObjectTypedSharedData::SharedTypedPath & path_,
    size_t path_index_,
    size_t num_paths_,
    const String & subcolumn_name_,
    size_t subcolumn_array_level_)
    : SerializationWrapper(nested_)
    , path(path_)
    , path_index(path_index_)
    , num_paths(num_paths_)
    , subcolumn_name(subcolumn_name_)
    , subcolumn_array_level(subcolumn_array_level_)
{
}

struct DeserializeBinaryBulkStateObjectTypedSharedDataPath : public ISerialization::DeserializeBinaryBulkState
{
    /// Shared by the readers of the column.
    ISerialization::DeserializeBinaryBulkStatePtr structure_state;
    /// The layout SEPARATE: the state of the nested serialization.
    ISerialization::DeserializeBinaryBulkStatePtr nested_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateObjectTypedSharedDataPath>(*this);
        new_state->structure_state = structure_state ? structure_state->clone(context) : nullptr;
        new_state->nested_state = nested_state ? nested_state->clone(context) : nullptr;
        return new_state;
    }
};

UInt128 SerializationObjectTypedSharedDataPath::getHash(
    const SerializationPtr & nested_,
    const SerializationObjectTypedSharedData::SharedTypedPath & path_,
    size_t path_index_,
    size_t num_paths_,
    const String & subcolumn_name_,
    size_t subcolumn_array_level_)
{
    SipHash hash;
    hash.update("ObjectTypedSharedDataPath");
    hash.update(nested_->getHash());
    hash.update(path_.name.size());
    hash.update(path_.name);
    auto type_name = path_.type->getName();
    hash.update(type_name.size());
    hash.update(type_name);
    hash.update(path_.serialization->getHash());
    hash.update(path_index_);
    hash.update(num_paths_);
    hash.update(subcolumn_name_.size());
    hash.update(subcolumn_name_);
    hash.update(subcolumn_array_level_);
    return hash.get128();
}

SerializationPtr SerializationObjectTypedSharedDataPath::create(
    const SerializationPtr & nested_,
    const SerializationObjectTypedSharedData::SharedTypedPath & path_,
    size_t path_index_,
    size_t num_paths_,
    const String & subcolumn_name_,
    size_t subcolumn_array_level_)
{
    if (!nested_->supportsPooling() || !path_.serialization->supportsPooling())
        return std::shared_ptr<ISerialization>(
            new SerializationObjectTypedSharedDataPath(nested_, path_, path_index_, num_paths_, subcolumn_name_, subcolumn_array_level_));
    return ISerialization::pooled(
        getHash(nested_, path_, path_index_, num_paths_, subcolumn_name_, subcolumn_array_level_),
        [&] { return new SerializationObjectTypedSharedDataPath(nested_, path_, path_index_, num_paths_, subcolumn_name_, subcolumn_array_level_); });
}

size_t SerializationObjectTypedSharedDataPath::allocatedBytes() const
{
    return sizeof(*this) + path.name.capacity() + subcolumn_name.capacity();
}

void SerializationObjectTypedSharedDataPath::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectTypedSharedData);
    SCOPE_EXIT({
        settings.path.pop_back();
        settings.path.pop_back();
    });

    const auto * deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateObjectTypedSharedDataPath>(data.deserialize_state) : nullptr;

    /// Without a reader's state the layout of the part is not known, only the header.
    if (!deserialize_state)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataHeader);
        callback(settings.path);
        settings.path.pop_back();
        return;
    }

    const auto * structure = checkAndGetState<SerializationObjectTypedSharedData::DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(deserialize_state->structure_state);
    if (structure->header->layout == SerializationObjectTypedSharedData::Layout::SEPARATE)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataHeader);
        callback(settings.path);
        settings.path.pop_back();

        settings.path.push_back(Substream::ObjectTypedSharedDataPaths);
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path.name;
        auto path_data = SubstreamData(nested_serialization)
                             .withType(data.type)
                             .withColumn(data.column)
                             .withSerializationInfo(data.serialization_info)
                             .withDeserializeState(deserialize_state->nested_state);
        settings.path.back().data = path_data;
        nested_serialization->enumerateStreams(settings, callback, path_data);
        settings.path.pop_back();
        settings.path.pop_back();
        return;
    }

    /// The identity element keys the path's cache entries.
    settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(path.name));
    SCOPE_EXIT(settings.path.pop_back());

    /// The path's bytes of the shared data stream, for the part's subcolumn sizes.
    SerializationObjectTypedSharedData::enumerateTypedSharedDataStreams(
        settings, callback, SerializationObjectTypedSharedData::pathsSizeHint(deserialize_state->structure_state, path_index, 1));
}

void SerializationObjectTypedSharedDataPath::serializeBinaryBulkStatePrefix(
    const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationObjectTypedSharedDataPath");
}

void SerializationObjectTypedSharedDataPath::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationObjectTypedSharedDataPath");
}

void SerializationObjectTypedSharedDataPath::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationObjectTypedSharedDataPath");
}

void SerializationObjectTypedSharedDataPath::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    if (settings.data_part_type == MergeTreeDataPartType::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Shared typed path {} of Object is read outside a data part", path.name);

    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectTypedSharedData);
    SCOPE_EXIT({
        settings.path.pop_back();
        settings.path.pop_back();
    });

    auto structure_state = SerializationObjectTypedSharedData::deserializeStructureStatePrefix(settings, cache, num_paths);
    if (!structure_state)
        return;

    auto path_state = std::make_shared<DeserializeBinaryBulkStateObjectTypedSharedDataPath>();
    path_state->structure_state = std::move(structure_state);
    auto * structure
        = checkAndGetState<SerializationObjectTypedSharedData::DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(path_state->structure_state);
    /// The path, or its subcolumn, is read like that of an ordinary typed path.
    if (structure->header->layout == SerializationObjectTypedSharedData::Layout::SEPARATE)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataPaths);
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path.name;
        nested_serialization->deserializeBinaryBulkStatePrefix(settings, path_state->nested_state, cache);
        settings.path.pop_back();
        settings.path.pop_back();
    }
    else
    {
        /// A subcolumn reader registers the whole path too: it is extracted from the decoded path.
        structure->requestPath(path_index, path);
    }

    state = std::move(path_state);
}

void SerializationObjectTypedSharedDataPath::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    /// The column is absent from the part: the prefix found no header, and the reader fills the defaults.
    if (!state)
        return;

    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectTypedSharedData);
    SCOPE_EXIT({
        settings.path.pop_back();
        settings.path.pop_back();
    });

    auto * path_state = checkAndGetState<DeserializeBinaryBulkStateObjectTypedSharedDataPath>(state);
    auto * structure = checkAndGetState<SerializationObjectTypedSharedData::DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(path_state->structure_state);
    if (structure->header->layout == SerializationObjectTypedSharedData::Layout::SEPARATE)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataPaths);
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path.name;
        nested_serialization->deserializeBinaryBulkWithMultipleStreams(column, limit, settings, path_state->nested_state, cache);
        settings.path.pop_back();
        settings.path.pop_back();
        return;
    }

    if (subcolumn_name.empty())
    {
        if (SerializationObjectTypedSharedData::insertPathFromCache(column, path.name, settings, cache))
            return;
        SerializationObjectTypedSharedData::deserializeRequestedPaths(
            limit, settings, *structure, cache, [&](size_t index) -> IColumn * { return index == path_index ? &column : nullptr; });
        return;
    }

    /// The subcolumn comes out of the path's column of the call, decoded by this reader if no other did.
    settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(path.name));
    auto cached = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path);
    settings.path.pop_back();
    if (!cached)
    {
        SerializationObjectTypedSharedData::deserializeRequestedPaths(limit, settings, *structure, cache, [](size_t) -> IColumn * { return nullptr; });
        settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(path.name));
        cached = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path);
        settings.path.pop_back();
        if (!cached)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} of the typed shared data of Object is not in the substreams cache", path.name);
    }

    const auto & [path_column, num_read_rows] = *cached;
    auto subcolumn = path.type->getSubcolumn(subcolumn_name, path_column, subcolumn_array_level);
    column.insertRangeFrom(*subcolumn, subcolumn->size() - num_read_rows, num_read_rows);
}

}
