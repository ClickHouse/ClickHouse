#include <Columns/ColumnObject.h>
#include <DataTypes/Serializations/SerializationSubObjectTypedSharedData.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

SerializationSubObjectTypedSharedData::SerializationSubObjectTypedSharedData(
    const String & paths_prefix_, SharedTypedPaths paths_, size_t first_path_index_, size_t num_paths_)
    : paths_prefix(paths_prefix_)
    , paths(std::move(paths_))
    , first_path_index(first_path_index_)
    , num_paths(num_paths_)
{
    if (paths.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sub-object {} of the typed shared data of Object has no paths", paths_prefix);
}

struct DeserializeBinaryBulkStateSubObjectTypedSharedData : public ISerialization::DeserializeBinaryBulkState
{
    /// Shared by the readers of the column.
    ISerialization::DeserializeBinaryBulkStatePtr structure_state;
    /// The states of the paths' serializations, in path order: as ordinary typed paths in the layout SEPARATE, over
    /// the regions in the layout REGIONS.
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> path_states;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateSubObjectTypedSharedData>(*this);
        new_state->structure_state = structure_state ? structure_state->clone(context) : nullptr;
        for (auto & path_state : new_state->path_states)
            path_state = path_state ? path_state->clone(context) : nullptr;
        return new_state;
    }
};

UInt128 SerializationSubObjectTypedSharedData::getHash(
    const String & paths_prefix_, const SharedTypedPaths & paths_, size_t first_path_index_, size_t num_paths_)
{
    SipHash hash;
    hash.update("SubObjectTypedSharedData");
    hash.update(paths_prefix_.size());
    hash.update(paths_prefix_);
    hash.update(SerializationObjectTypedSharedData::getHash(paths_));
    hash.update(first_path_index_);
    hash.update(num_paths_);
    return hash.get128();
}

SerializationPtr SerializationSubObjectTypedSharedData::create(
    const String & paths_prefix_, SharedTypedPaths paths_, size_t first_path_index_, size_t num_paths_)
{
    bool pooling = std::ranges::all_of(paths_, [](const auto & path) { return path.serialization->supportsPooling(); });
    if (!pooling)
        return std::shared_ptr<ISerialization>(
            new SerializationSubObjectTypedSharedData(paths_prefix_, std::move(paths_), first_path_index_, num_paths_));

    return ISerialization::pooled(
        getHash(paths_prefix_, paths_, first_path_index_, num_paths_),
        [&] { return new SerializationSubObjectTypedSharedData(paths_prefix_, std::move(paths_), first_path_index_, num_paths_); });
}

size_t SerializationSubObjectTypedSharedData::allocatedBytes() const
{
    size_t bytes = sizeof(*this) + paths_prefix.capacity() + paths.capacity() * sizeof(SharedTypedPaths::value_type);
    for (const auto & path : paths)
        bytes += path.name.capacity();
    return bytes;
}

bool SerializationSubObjectTypedSharedData::supportsPooling() const
{
    return std::ranges::all_of(paths, [](const auto & path) { return path.serialization->supportsPooling(); });
}

void SerializationSubObjectTypedSharedData::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    /// The caller has pushed ObjectData and ObjectTypedSharedData.
    const auto * deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateSubObjectTypedSharedData>(data.deserialize_state) : nullptr;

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
        for (size_t i = 0; i != paths.size(); ++i)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = paths[i].name;
            auto path_data = SubstreamData(paths[i].serialization)
                                 .withType(paths[i].type)
                                 .withSerializationInfo(data.serialization_info)
                                 .withDeserializeState(deserialize_state->path_states[i]);
            settings.path.back().data = path_data;
            paths[i].serialization->enumerateStreams(settings, callback, path_data);
            settings.path.pop_back();
        }
        settings.path.pop_back();
        return;
    }

    /// Each path is listed behind its identity element: read over its regions, the header and the streams of the path's
    /// serialization with the views of their regions; otherwise its bytes of the plain layout's data stream.
    for (size_t i = 0; i != paths.size(); ++i)
    {
        settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(paths[i].name));
        if (structure->readsFromRegions(first_path_index + i))
        {
            settings.path.push_back(Substream::ObjectTypedSharedDataHeader);
            callback(settings.path);
            settings.path.pop_back();

            auto path_data = SubstreamData(paths[i].serialization).withType(paths[i].type).withDeserializeState(deserialize_state->path_states[i]);
            SerializationObjectTypedSharedData::enumeratePathRegionsStreams(settings, callback, *structure, first_path_index + i, path_data);
        }
        else
        {
            SerializationObjectTypedSharedData::enumerateTypedSharedDataStreams(
                settings, callback, SerializationObjectTypedSharedData::pathsSizeHint(deserialize_state->structure_state, first_path_index + i, 1));
        }
        settings.path.pop_back();
    }
}

void SerializationSubObjectTypedSharedData::serializeBinaryBulkStatePrefix(
    const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationSubObjectTypedSharedData");
}

void SerializationSubObjectTypedSharedData::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationSubObjectTypedSharedData");
}

void SerializationSubObjectTypedSharedData::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationSubObjectTypedSharedData");
}

void SerializationSubObjectTypedSharedData::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    if (settings.data_part_type == MergeTreeDataPartType::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sub-object {} of the typed shared data of Object is read outside a data part", paths_prefix);

    /// The caller has pushed ObjectData and ObjectTypedSharedData. The structure state of the column is shared with its
    /// other readers.
    auto structure_state = SerializationObjectTypedSharedData::deserializeStructureStatePrefix(settings, cache, num_paths);
    if (!structure_state)
        return;

    auto sub_object_state = std::make_shared<DeserializeBinaryBulkStateSubObjectTypedSharedData>();
    sub_object_state->structure_state = std::move(structure_state);
    auto * structure
        = checkAndGetState<SerializationObjectTypedSharedData::DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(sub_object_state->structure_state);
    auto & path_states = sub_object_state->path_states;
    path_states.resize(paths.size());
    /// The paths are read like ordinary typed paths.
    if (structure->header->layout == SerializationObjectTypedSharedData::Layout::SEPARATE)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataPaths);
        for (size_t i = 0; i != paths.size(); ++i)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = paths[i].name;
            paths[i].serialization->deserializeBinaryBulkStatePrefix(settings, path_states[i], cache);
            settings.path.pop_back();
        }
        settings.path.pop_back();
    }
    else
    {
        /// A sub-object wider than the threshold reads its paths from the plain layout rather than over their regions.
        bool from_plain_layout = paths.size() > settings.object_shared_data_max_sub_object_paths_to_read_separately;
        for (size_t i = 0; i != paths.size(); ++i)
        {
            structure->requestPath(first_path_index + i, paths[i], from_plain_layout);
            if (!structure->readsFromRegions(first_path_index + i))
                continue;
            settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(paths[i].name));
            SCOPE_EXIT(settings.path.pop_back());
            SerializationObjectTypedSharedData::deserializePathRegionsPrefix(
                settings, *structure, first_path_index + i, *paths[i].serialization, path_states[i], cache);
        }
    }

    state = std::move(sub_object_state);
}

void SerializationSubObjectTypedSharedData::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    /// The column is absent from the part: the prefix found no header, and the reader fills the defaults.
    if (!state)
        return;

    auto & typed_paths = assert_cast<ColumnObject &>(column).getTypedPaths();
    auto own_column = [&](size_t i) -> IColumn & { return *typed_paths.at(paths[i].name.substr(paths_prefix.size())); };

    auto * sub_object_state = checkAndGetState<DeserializeBinaryBulkStateSubObjectTypedSharedData>(state);
    auto * structure = checkAndGetState<SerializationObjectTypedSharedData::DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(sub_object_state->structure_state);
    auto & path_states = sub_object_state->path_states;
    if (structure->header->layout == SerializationObjectTypedSharedData::Layout::SEPARATE)
    {
        settings.path.push_back(Substream::ObjectTypedSharedDataPaths);
        for (size_t i = 0; i != paths.size(); ++i)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = paths[i].name;
            paths[i].serialization->deserializeBinaryBulkWithMultipleStreams(own_column(i), limit, settings, path_states[i], cache);
            settings.path.pop_back();
        }
        settings.path.pop_back();
        return;
    }

    /// The caller has pushed ObjectData and ObjectTypedSharedData. A path read over its regions is read on its own, and
    /// shares its streams with the other readers of the path through the substreams cache, as a Wide column does.
    /// Another reader may have flagged some of the paths for the plain layout, so the sub-object can read from both.
    std::vector<size_t> plain_layout_paths;
    for (size_t i = 0; i != paths.size(); ++i)
    {
        if (!structure->readsFromRegions(first_path_index + i))
        {
            plain_layout_paths.push_back(i);
            continue;
        }
        settings.path.push_back(SerializationObjectTypedSharedData::getPathElement(paths[i].name));
        SCOPE_EXIT(settings.path.pop_back());
        SerializationObjectTypedSharedData::deserializePathRegions(
            own_column(i), limit, settings, *structure, first_path_index + i, *paths[i].serialization, path_states[i], cache);
    }

    if (plain_layout_paths.empty())
        return;

    /// The first reader of the plain layout in a call decodes every path read from it, so either all of them are in the
    /// cache or none is.
    if (SerializationObjectTypedSharedData::insertPathFromCache(
            own_column(plain_layout_paths.front()), paths[plain_layout_paths.front()].name, settings, cache))
    {
        for (size_t i : plain_layout_paths | std::views::drop(1))
        {
            if (!SerializationObjectTypedSharedData::insertPathFromCache(own_column(i), paths[i].name, settings, cache))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} of the typed shared data of Object is not in the substreams cache", paths[i].name);
        }
        return;
    }

    /// The decode asks only for the paths it reads from the plain layout.
    SerializationObjectTypedSharedData::deserializePlainLayoutPaths(
        limit,
        settings,
        *structure,
        cache,
        [&](size_t path_index) -> IColumn *
        {
            if (path_index < first_path_index || path_index >= first_path_index + paths.size())
                return nullptr;
            return &own_column(path_index - first_path_index);
        });
}

}
