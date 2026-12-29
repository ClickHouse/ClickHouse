#include <Common/SipHash.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/Serializations/SerializationObject.h>
#include <DataTypes/Serializations/SerializationObjectDistinctPaths.h>
#include <DataTypes/Serializations/SerializationObjectSharedData.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

SerializationObjectDistinctPaths::SerializationObjectDistinctPaths(const std::vector<String> & typed_paths_)
    : typed_paths(typed_paths_)
{
    const auto & shared_data_type = DataTypeObject::getTypeOfSharedData();
    shared_data_paths_serialization = shared_data_type->getSubcolumnSerialization("paths", shared_data_type->getDefaultSerialization());
}


UInt128 SerializationObjectDistinctPaths::getHash(const std::vector<String> & typed_paths_)
{
    SipHash hash;
    hash.update("ObjectDistinctPaths");
    for (const auto & path : typed_paths_)
    {
        hash.update(path.size());
        hash.update(path);
    }
    /// shared_data_paths_serialization is always derived from the static
    /// DataTypeObject::getTypeOfSharedData() type, so it is the same for all
    /// instances and does not need to be part of the distinguishing hash.
    return hash.get128();
}

SerializationPtr SerializationObjectDistinctPaths::create(const std::vector<String> & typed_paths_)
{
    /// shared_data_paths_serialization is always derived from the static
    /// DataTypeObject::getTypeOfSharedData() type, which always supports pooling,
    /// but we check for consistency with other composite serializations.
    auto result = std::shared_ptr<ISerialization>(new SerializationObjectDistinctPaths(typed_paths_));
    if (!result->supportsPooling())
        return result;
    return ISerialization::pooled(getHash(typed_paths_), [&] { return new SerializationObjectDistinctPaths(typed_paths_); });
}

bool SerializationObjectDistinctPaths::isDistinctPathsSubcolumn(const SubstreamPath & path)
{
    return !path.empty() && path.back().type == Substream::ObjectDistinctPaths;
}

namespace
{
struct DeserializeBinaryBulkStateObjectDistinctPaths : public ISerialization::DeserializeBinaryBulkState
{
    /// State of the whole Object column structure.
    ISerialization::DeserializeBinaryBulkStatePtr object_structure_state;
    /// State of the shared data in MAP serialization.
    ISerialization::DeserializeBinaryBulkStatePtr shared_data_paths_state;
    /// States of the bucketed shared data in MAP_WITH_BUCKETS serialization.
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> bucket_shared_data_paths_state;
    /// States of the bucketed shared data in ADVANCED serialization.
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> bucket_shared_data_structure_states;

    /// We want to insert dynamic and typed paths only once per deserialization.
    bool insert_dynamic_and_typed_paths = true;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateObjectDistinctPaths>(*this);
        new_state->object_structure_state = object_structure_state ? object_structure_state->clone(context) : nullptr;
        new_state->shared_data_paths_state = shared_data_paths_state ? shared_data_paths_state->clone(context) : nullptr;
        for (size_t bucket = 0; bucket != bucket_shared_data_paths_state.size(); ++bucket)
            new_state->bucket_shared_data_paths_state[bucket] = bucket_shared_data_paths_state[bucket] ? bucket_shared_data_paths_state[bucket]->clone(context) : nullptr;
        for (size_t bucket = 0; bucket != bucket_shared_data_structure_states.size(); ++bucket)
            new_state->bucket_shared_data_structure_states[bucket] = bucket_shared_data_structure_states[bucket] ? bucket_shared_data_structure_states[bucket]->clone(context) : nullptr;
        return new_state;
    }
};
}

void SerializationObjectDistinctPaths::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    settings.path.push_back(Substream::ObjectStructure);
    callback(settings.path);
    settings.path.pop_back();

    if (!data.deserialize_state)
        return;

    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectSharedData);

    const auto * deserialize_state = checkAndGetState<DeserializeBinaryBulkStateObjectDistinctPaths>(data.deserialize_state);
    const auto * object_structure_state = checkAndGetState<SerializationObject::DeserializeBinaryBulkStateObjectStructure>(deserialize_state->object_structure_state);
    switch (object_structure_state->shared_data_serialization_version.value)
    {
        case SerializationObjectSharedData::SerializationVersion::MAP:
        {
            auto shared_data_paths_data = data;
            shared_data_paths_data.deserialize_state = deserialize_state->shared_data_paths_state;
            shared_data_paths_serialization->enumerateStreams(settings, callback, shared_data_paths_data);
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS:
        {
            for (size_t bucket = 0; bucket < object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;
                auto shared_data_paths_data = data;
                shared_data_paths_data.deserialize_state = deserialize_state->bucket_shared_data_paths_state[bucket];
                shared_data_paths_serialization->enumerateStreams(settings, callback, shared_data_paths_data);
                settings.path.pop_back();
            }
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::ADVANCED:
        case SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED:
        {
            for (size_t bucket = 0; bucket < object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;

                if (settings.use_specialized_prefixes_and_suffixes_substreams)
                {
                    addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructurePrefix);
                    addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructureSuffix);
                }
                else
                {
                    addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructure);
                }

                settings.path.pop_back();
            }
            break;
        }
    }

    settings.path.pop_back();
    settings.path.pop_back();
}

void SerializationObjectDistinctPaths::serializeBinaryBulkStatePrefix(
    const IColumn &, ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationObjectDistinctPaths");
}

void SerializationObjectDistinctPaths::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationObjectDistinctPaths");
}

void SerializationObjectDistinctPaths::serializeBinaryBulkStateSuffix(
    ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationObjectDistinctPaths");
}


void SerializationObjectDistinctPaths::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    auto object_distinct_paths_state = std::make_shared<DeserializeBinaryBulkStateObjectDistinctPaths>();
    if (settings.data_part_type == MergeTreeDataPartType::Wide)
    {
        /// Queries do not read the statistics of Wide parts, so a structure cached by another subcolumn may lack them.
        const auto read_statistics = std::exchange(settings.read_statistics, DeserializeBinaryBulkSettings::StatisticsMode::READ);
        object_distinct_paths_state->object_structure_state = SerializationObject::deserializeObjectStructureStatePrefix(settings, nullptr);
        settings.read_statistics = read_statistics;
    }
    else
    {
        object_distinct_paths_state->object_structure_state = SerializationObject::deserializeObjectStructureStatePrefix(settings, cache);
    }
    if (!object_distinct_paths_state->object_structure_state)
        return;

    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectSharedData);

    const auto * object_structure_state = checkAndGetState<SerializationObject::DeserializeBinaryBulkStateObjectStructure>(object_distinct_paths_state->object_structure_state);
    switch (object_structure_state->shared_data_serialization_version.value)
    {
        case SerializationObjectSharedData::SerializationVersion::MAP:
        {
            shared_data_paths_serialization->deserializeBinaryBulkStatePrefix(settings, object_distinct_paths_state->shared_data_paths_state, cache);
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS:
        {
            object_distinct_paths_state->bucket_shared_data_paths_state.resize(object_structure_state->shared_data_buckets);
            for (size_t bucket = 0; bucket != object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;
                shared_data_paths_serialization->deserializeBinaryBulkStatePrefix(settings, object_distinct_paths_state->bucket_shared_data_paths_state[bucket], cache);
                settings.path.pop_back();
            }
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::ADVANCED:
        case SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED:
        {
            object_distinct_paths_state->bucket_shared_data_structure_states.resize(object_structure_state->shared_data_buckets);
            for (size_t bucket = 0; bucket != object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;
                object_distinct_paths_state->bucket_shared_data_structure_states[bucket] = SerializationObjectSharedData::deserializeStructureStatePrefix(settings, cache);
                auto * shared_data_structure_state_concrete = checkAndGetState<SerializationObjectSharedData::DeserializeBinaryBulkStateObjectSharedDataStructure>(object_distinct_paths_state->bucket_shared_data_structure_states[bucket]);
                /// Specify that we need the list of all paths.
                shared_data_structure_state_concrete->need_all_paths = true;
                settings.path.pop_back();
            }
            break;
        }
    }

    settings.path.pop_back();
    settings.path.pop_back();
    state = std::move(object_distinct_paths_state);
}

void SerializationObjectDistinctPaths::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (!state)
        return;

    if (limit == 0)
        return;

    auto & array_column = assert_cast<ColumnArray &>(column);
    auto & paths_column = assert_cast<ColumnString &>(array_column.getData());
    auto * object_distinct_paths_state = checkAndGetState<DeserializeBinaryBulkStateObjectDistinctPaths>(state);
    auto * object_structure_state = checkAndGetState<SerializationObject::DeserializeBinaryBulkStateObjectStructure>(object_distinct_paths_state->object_structure_state);
    if (object_distinct_paths_state->insert_dynamic_and_typed_paths)
    {
        for (const auto & path : typed_paths)
            paths_column.insertData(path.data(), path.size());

        /// Wide parts count the non-null values of each dynamic path over all written rows, so 0 means the part has none.
        const ColumnObject::Statistics * statistics
            = settings.data_part_type == MergeTreeDataPartType::Wide ? object_structure_state->statistics.get() : nullptr;
        for (const auto & path : *object_structure_state->sorted_dynamic_paths)
        {
            if (statistics)
            {
                auto it = statistics->dynamic_paths_statistics.find(path);
                if (it != statistics->dynamic_paths_statistics.end() && it->second == 0)
                    continue;
            }
            paths_column.insertData(path.data(), path.size());
        }
        object_distinct_paths_state->insert_dynamic_and_typed_paths = false;
    }

    size_t num_new_rows = 0;
    settings.path.push_back(Substream::ObjectData);
    settings.path.push_back(Substream::ObjectSharedData);
    switch (object_structure_state->shared_data_serialization_version.value)
    {
        case SerializationObjectSharedData::SerializationVersion::MAP:
        {
            auto shared_data_paths_column = column.cloneEmpty();
            shared_data_paths_serialization->deserializeBinaryBulkWithMultipleStreams(
                *shared_data_paths_column,
                limit,
                settings,
                object_distinct_paths_state->shared_data_paths_state,
                cache);

            const auto & shared_data_paths_array_column = assert_cast<const ColumnArray &>(*shared_data_paths_column);
            paths_column.insertRangeFrom(shared_data_paths_array_column.getData(), 0, shared_data_paths_array_column.getData().size());
            num_new_rows = shared_data_paths_column->size();
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS:
        {
            for (size_t bucket = 0; bucket < object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;
                auto bucket_shared_data_paths_column = column.cloneEmpty();
                shared_data_paths_serialization->deserializeBinaryBulkWithMultipleStreams(
                    *bucket_shared_data_paths_column,
                    limit,
                    settings,
                    object_distinct_paths_state->bucket_shared_data_paths_state[bucket],
                    cache);
                settings.path.pop_back();

                const auto & shared_data_paths_array_column = assert_cast<const ColumnArray &>(*bucket_shared_data_paths_column);
                paths_column.insertRangeFrom(shared_data_paths_array_column.getData(), 0, shared_data_paths_array_column.getData().size());

                if (bucket == 0)
                    num_new_rows = bucket_shared_data_paths_column->size();
                /// All buckets store the same rows, and the number of rows of the first one is used as
                /// the number of rows of the result.
                else if (bucket_shared_data_paths_column->size() != num_new_rows)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Bucket {} of Object shared data has {} rows, but bucket 0 has {} rows",
                        bucket,
                        bucket_shared_data_paths_column->size(),
                        num_new_rows);
            }
            break;
        }
        case SerializationObjectSharedData::SerializationVersion::ADVANCED:
        case SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED:
        {
            std::shared_ptr<SerializationObjectSharedData::ChunkStructures> first_bucket_chunk_structures;
            for (size_t bucket = 0; bucket < object_structure_state->shared_data_buckets; ++bucket)
            {
                settings.path.push_back(Substream::Bucket);
                settings.path.back().bucket = bucket;

                auto * shared_data_structure_state = checkAndGetState<SerializationObjectSharedData::DeserializeBinaryBulkStateObjectSharedDataStructure>(object_distinct_paths_state->bucket_shared_data_structure_states[bucket]);
                auto chunk_structures = SerializationObjectSharedData::deserializeStructure(limit, settings, *shared_data_structure_state, cache);
                if (bucket == 0)
                    first_bucket_chunk_structures = chunk_structures;
                else
                    SerializationObjectSharedData::checkChunksMatchFirstBucket(*chunk_structures, *first_bucket_chunk_structures, bucket);

                for (const auto & chunk_structure : *chunk_structures)
                {
                    for (const auto & path : chunk_structure.all_paths)
                        paths_column.insertData(path.data(), path.size());

                    if (bucket == 0)
                        num_new_rows += chunk_structure.limit;
                }
                settings.path.pop_back();
            }
            break;
        }
    }

    /// The streams may return no rows at all, and then there is no first row to hold the paths.
    if (num_new_rows != 0)
    {
        array_column.getOffsets().push_back(paths_column.size());
        array_column.insertManyDefaults(num_new_rows - 1);
    }

    settings.path.pop_back();
    settings.path.pop_back();
}

size_t SerializationObjectDistinctPaths::allocatedBytes() const
{
    size_t bytes = sizeof(*this);
    bytes += typed_paths.capacity() * sizeof(String);
    for (const auto & path : typed_paths)
        bytes += path.capacity();
    return bytes;
}

}
