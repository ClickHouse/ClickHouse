#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationSubObjectSharedData.h>
#include <DataTypes/Serializations/SerializationObjectHelpers.h>
#include <DataTypes/DataTypeObject.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnVariant.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

SerializationSubObjectSharedData::SerializationSubObjectSharedData(
    SerializationObjectSharedData::SerializationVersion serialization_version_,
    size_t buckets_,
    const String & paths_prefix_,
    const DataTypePtr & dynamic_type_,
    const SerializationPtr & dynamic_serialization_,
    const DataTypePtr & default_path_type_)
    : serialization_version(serialization_version_)
    , buckets(buckets_)
    , paths_prefix(paths_prefix_)
    , dynamic_type(dynamic_type_)
    , dynamic_serialization(dynamic_serialization_)
    , default_path_type(default_path_type_)
    , serialization_map(DataTypeObject::getTypeOfSharedData(default_path_type)->getDefaultSerialization())
{
}

UInt128 SerializationSubObjectSharedData::getHash(
    SerializationObjectSharedData::SerializationVersion serialization_version_,
    size_t buckets_,
    const String & paths_prefix_,
    const DataTypePtr & dynamic_type_,
    const SerializationPtr & dynamic_serialization_,
    const DataTypePtr & default_path_type_)
{
    SipHash hash;
    hash.update("SubObjectSharedData");
    hash.update(static_cast<int>(serialization_version_.value));
    hash.update(buckets_);
    hash.update(paths_prefix_.size());
    hash.update(paths_prefix_);
    auto dynamic_type_name = dynamic_type_->getName();
    hash.update(dynamic_type_name.size());
    hash.update(dynamic_type_name);
    hash.update(dynamic_serialization_->getHash());
    auto default_path_type_name = default_path_type_ ? default_path_type_->getName() : "";
    hash.update(default_path_type_name.size());
    hash.update(default_path_type_name);
    return hash.get128();
}

SerializationPtr SerializationSubObjectSharedData::create(
    SerializationObjectSharedData::SerializationVersion serialization_version_,
    size_t buckets_,
    const String & paths_prefix_,
    const DataTypePtr & dynamic_type_,
    const SerializationPtr & dynamic_serialization_,
    const DataTypePtr & default_path_type_)
{
    if (!dynamic_serialization_->supportsPooling())
        return std::shared_ptr<SerializationSubObjectSharedData>(new SerializationSubObjectSharedData(serialization_version_, buckets_, paths_prefix_, dynamic_type_, dynamic_serialization_, default_path_type_));
    return ISerialization::pooled(getHash(serialization_version_, buckets_, paths_prefix_, dynamic_type_, dynamic_serialization_, default_path_type_), [&] { return new SerializationSubObjectSharedData(serialization_version_, buckets_, paths_prefix_, dynamic_type_, dynamic_serialization_, default_path_type_); });
}

struct DeserializeBinaryBulkStateSubObjectSharedData : public ISerialization::DeserializeBinaryBulkState
{
    ISerialization::DeserializeBinaryBulkStatePtr map_state;

    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> bucket_map_states;
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> bucket_structure_states;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateSubObjectSharedData>(*this);
        new_state->map_state = map_state ? map_state->clone(context) : nullptr;
        for (size_t bucket = 0; bucket != bucket_map_states.size(); ++bucket)
            new_state->bucket_map_states[bucket] = bucket_map_states[bucket] ? bucket_map_states[bucket]->clone(context) : nullptr;
        for (size_t bucket = 0; bucket != bucket_structure_states.size(); ++bucket)
            new_state->bucket_structure_states[bucket] = bucket_structure_states[bucket] ? bucket_structure_states[bucket]->clone(context) : nullptr;
        return new_state;
    }
};

void SerializationSubObjectSharedData::enumerateStreams(
    ISerialization::EnumerateStreamsSettings & settings,
    const ISerialization::StreamCallback & callback,
    const ISerialization::SubstreamData & data) const
{
    const auto * sub_object_shared_data_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateSubObjectSharedData>(data.deserialize_state) : nullptr;

    if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP)
    {
        auto map_data = SubstreamData(serialization_map)
                            .withColumn(data.column)
                            .withType(data.type)
                            .withSerializationInfo(data.serialization_info)
                            .withDeserializeState(sub_object_shared_data_state ? sub_object_shared_data_state->map_state : nullptr);
        serialization_map->enumerateStreams(settings, callback, map_data);
        return;
    }

    /// Other 2 serializations MAP_WITH_BUCKETS and ADVAMCED support buckets.
    /// Paths with our prefix can be in any bucket, so we will need to check them all.
    for (size_t bucket = 0; bucket != buckets; ++bucket)
    {
        settings.path.push_back(Substream::Bucket);
        settings.path.back().bucket = bucket;
        if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS)
        {
            auto map_data = SubstreamData(serialization_map)
                                .withColumn(data.column)
                                .withType(data.type)
                                .withSerializationInfo(data.serialization_info)
                                .withDeserializeState(sub_object_shared_data_state ? sub_object_shared_data_state->bucket_map_states[bucket] : nullptr);
            serialization_map->enumerateStreams(settings, callback, map_data);
        }
        else if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED
                 || serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED)
        {
            if (settings.use_specialized_prefixes_and_suffixes_substreams)
                addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructurePrefix);
            else
                addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructure);

            addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataData);
            addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataPathsMarks);

            /// A sub-object always reads whole paths matching the prefix and extracts sub-paths in memory
            /// (subcolumns of such paths are removed from requested_paths_subcolumns in deserializeBinaryBulkStatePrefix),
            /// so Substreams/SubstreamsMarks/PathsSubstreamsMetadata are never read here. Don't enumerate them,
            /// otherwise prefetching opens files we never read.

            if (settings.use_specialized_prefixes_and_suffixes_substreams)
                addSubstreamAndCallCallback(settings.path, callback, Substream::ObjectSharedDataStructureSuffix);
        }
        else
        {
            /// If we add new serialization version in future and forget to implement something, better to get an exception instead of doing nothing.
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "enumerateStreams is not implemented for shared data serialization version {}", serialization_version.value);
        }

        settings.path.pop_back();
    }
}

void SerializationSubObjectSharedData::serializeBinaryBulkStatePrefix(
    const IColumn &, ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationSubObjectSharedData");
}

void SerializationSubObjectSharedData::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationSubObjectSharedData");
}

void SerializationSubObjectSharedData::serializeBinaryBulkStateSuffix(
    ISerialization::SerializeBinaryBulkSettings &, ISerialization::SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationSubObjectSharedData");
}

void SerializationSubObjectSharedData::deserializeBinaryBulkStatePrefix(
    ISerialization::DeserializeBinaryBulkSettings & settings,
    ISerialization::DeserializeBinaryBulkStatePtr & state,
    ISerialization::SubstreamsDeserializeStatesCache * cache) const
{
    auto shared_data_state = std::make_shared<DeserializeBinaryBulkStateSubObjectSharedData>();

    if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP)
    {
        serialization_map->deserializeBinaryBulkStatePrefix(settings, shared_data_state->map_state, cache);
    }
    else if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS)
    {
        shared_data_state->bucket_map_states.resize(buckets);
        for (size_t bucket = 0; bucket != buckets; ++bucket)
        {
            settings.path.push_back(Substream::Bucket);
            settings.path.back().bucket = bucket;
            serialization_map->deserializeBinaryBulkStatePrefix(settings, shared_data_state->bucket_map_states[bucket], cache);
            settings.path.pop_back();
        }
    }
    else if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED
             || serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED)
    {
        shared_data_state->bucket_structure_states.resize(buckets);
        for (size_t bucket = 0; bucket != buckets; ++bucket)
        {
            settings.path.push_back(Substream::Bucket);
            settings.path.back().bucket = bucket;
            shared_data_state->bucket_structure_states[bucket] = SerializationObjectSharedData::deserializeStructureStatePrefix(settings, cache);
            auto * structure_state_concrete = checkAndGetState<SerializationObjectSharedData::DeserializeBinaryBulkStateObjectSharedDataStructure>(shared_data_state->bucket_structure_states[bucket]);
            structure_state_concrete->requested_paths_prefixes.push_back(paths_prefix);
            /// All paths that matches the prefix will be read, so if we requested subcolumns of such paths, remove them from
            /// requested_paths_subcolumns so we don't deserialize them but extract from path data in memory.
            std::erase_if(structure_state_concrete->requested_paths_subcolumns, [&](const auto & pair) { return pair.first.starts_with(paths_prefix); });
            settings.path.pop_back();
        }
    }
    else
    {
        /// If we add new serialization version in future and forget to implement something, better to get an exception instead of doing nothing.
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "deserializeBinaryBulkStatePrefix is not implemented for shared data serialization version {}", serialization_version.value);
    }

    state = std::move(shared_data_state);
}

void SerializationSubObjectSharedData::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    ISerialization::DeserializeBinaryBulkSettings & settings,
    ISerialization::DeserializeBinaryBulkStatePtr & state,
    ISerialization::SubstreamsCache * cache) const
{
    if (!state)
        return;

    auto * sub_object_shared_data_state = checkAndGetState<DeserializeBinaryBulkStateSubObjectSharedData>(state);

    if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP)
    {
        /// Read shared data map column.
        size_t num_read_rows = 0;
        ColumnPtr map_column;
        /// Check if we have map column in cache.
        if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
        {
            std::tie(map_column, num_read_rows) = *cached_column_with_num_read_rows;
        }
        /// If we don't have it in cache, deserialize the whole shared data map into a fresh column and cache it.
        else
        {
            auto mutable_map_column = DataTypeObject::getTypeOfSharedData(default_path_type)->createColumn();
            serialization_map->deserializeBinaryBulkWithMultipleStreams(*mutable_map_column, limit, settings, sub_object_shared_data_state->map_state, cache);
            num_read_rows = mutable_map_column->size();
            map_column = std::move(mutable_map_column);
            addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, map_column, num_read_rows);
        }

        size_t map_column_offset = map_column->size() - num_read_rows;

        /// Check if we don't have any paths in shared data in current range.
        const auto & offsets = assert_cast<const ColumnArray &>(*map_column).getOffsets();
        if (offsets.back() == offsets[ssize_t(map_column_offset) - 1])
        {
            column.insertManyDefaults(limit);
        }
        /// Iterate over new rows in map column and extract paths with requested prefix.
        else
        {
            auto [src_shared_data_paths, src_shared_data_values, src_shared_data_offsets] = ColumnObject::getSharedDataPathsDefaultTypeValuesAndOffsets(*map_column);
            auto [dst_shared_data_paths, dst_shared_data_values, dst_shared_data_offsets] = ColumnObject::getSharedDataPathsDefaultTypeValuesAndOffsets(column);
            std::string_view prefix_ref(paths_prefix);
            for (size_t i = map_column_offset; i != map_column->size(); ++i)
            {
                size_t start = src_shared_data_offsets[ssize_t(i) - 1];
                size_t end = src_shared_data_offsets[ssize_t(i)];
                /// Paths are sorted inside each row in shared data map column.
                size_t lower_bound_index = ColumnObject::findPathLowerBoundInSharedData(prefix_ref, *src_shared_data_paths, start, end);
                for (; lower_bound_index != end; ++lower_bound_index)
                {
                    auto path = src_shared_data_paths->getDataAt(lower_bound_index);
                    if (!path.starts_with(paths_prefix))
                        break;

                    auto sub_path = path.substr(paths_prefix.size());
                    dst_shared_data_paths->insertData(sub_path.data(), sub_path.size());
                    dst_shared_data_values->insertFrom(*src_shared_data_values, lower_bound_index);
                }
                dst_shared_data_offsets->push_back(dst_shared_data_paths->size());
            }
        }
    }
    else if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS)
    {
        Columns bucket_map_columns(buckets);
        /// Read shared data map column from each bucket.
        for (size_t bucket = 0; bucket != buckets; ++bucket)
        {
            settings.path.push_back(Substream::Bucket);
            settings.path.back().bucket = bucket;

            /// Check if we have map column in cache.
            if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
            {
                bucket_map_columns[bucket] = cached_column_with_num_read_rows->first;
            }
            /// If we don't have it in cache, deserialize and put deserialized map in cache.
            else
            {
                auto mutable_bucket_column = DataTypeObject::getTypeOfSharedData(default_path_type)->createColumn();
                serialization_map->deserializeBinaryBulkWithMultipleStreams(*mutable_bucket_column, limit, settings, sub_object_shared_data_state->bucket_map_states[bucket], cache);
                bucket_map_columns[bucket] = std::move(mutable_bucket_column);
                addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, bucket_map_columns[bucket], bucket_map_columns[bucket]->size());
            }

            settings.path.pop_back();
        }

        /// Now we have map column from each bucket and can collect all paths with specified prefix from them.
        collectSharedDataFromBuckets(bucket_map_columns, column, &paths_prefix);
    }
    else if (serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED
             || serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED)
    {
        std::vector<std::shared_ptr<SerializationObjectSharedData::PathsDataChunks>> bucket_paths_data_chunks(buckets);
        /// We need to remember offset and limit from each chunk to know which rows to insert in the result.
        std::vector<std::pair<size_t, size_t>> chunks_offset_and_limit;
        std::shared_ptr<SerializationObjectSharedData::ChunkStructures> first_bucket_chunk_structures;
        for (size_t bucket = 0; bucket != buckets; ++bucket)
        {
            settings.path.push_back(Substream::Bucket);
            settings.path.back().bucket = bucket;

            auto * shared_data_structure_state = checkAndGetState<SerializationObjectSharedData::DeserializeBinaryBulkStateObjectSharedDataStructure>(sub_object_shared_data_state->bucket_structure_states[bucket]);
            auto chunk_structures = SerializationObjectSharedData::deserializeStructure(limit, settings, *shared_data_structure_state, cache);
            auto paths_infos_chunks = SerializationObjectSharedData::deserializePathsInfos(*chunk_structures, *shared_data_structure_state, settings, cache);
            auto path_data_type = default_path_type ? DataTypeObject::getTypeOfRuntimePaths(default_path_type) : dynamic_type;
            bucket_paths_data_chunks[bucket] = SerializationObjectSharedData::deserializePathsData(
                *chunk_structures, *paths_infos_chunks, *shared_data_structure_state, settings,
                path_data_type, default_path_type ? path_data_type->getDefaultSerialization() : dynamic_serialization, cache);

            /// Init offset and limit for each chunk.
            if (bucket == 0)
            {
                first_bucket_chunk_structures = chunk_structures;
                chunks_offset_and_limit.reserve(chunk_structures->size());
                for (size_t chunk_idx = 0; chunk_idx != chunk_structures->size(); ++chunk_idx)
                    chunks_offset_and_limit.emplace_back((*chunk_structures)[chunk_idx].offset, (*chunk_structures)[chunk_idx].limit);
            }
            else
            {
                SerializationObjectSharedData::checkChunksMatchFirstBucket(*chunk_structures, *first_bucket_chunk_structures, bucket);
            }

            settings.path.pop_back();
        }

        auto [shared_data_paths, shared_data_values, shared_data_offsets] = ColumnObject::getSharedDataPathsDefaultTypeValuesAndOffsets(column);
        const bool is_nullable_default = default_path_type && isNullableOrLowCardinalityNullable(default_path_type);
        for (size_t chunk_idx = 0; chunk_idx != bucket_paths_data_chunks[0]->size(); ++chunk_idx)
        {
            /// Collect list of all paths that match prefix from all buckets in this chunk.
            std::vector<std::pair<String, const IColumn *>> all_paths;
            for (const auto & paths_data_chunks : bucket_paths_data_chunks)
            {
                const auto & paths_data = (*paths_data_chunks)[chunk_idx].paths_data;
                for (const auto & [path, path_column] : paths_data)
                {
                    if (path.starts_with(paths_prefix))
                    {
                        auto sub_path = path.substr(paths_prefix.size());
                        all_paths.emplace_back(sub_path, path_column.get());
                    }
                }
            }

            /// Paths in shared data column are stored in sorted order.
            std::sort(all_paths.begin(), all_paths.end());
            auto [chunk_offset, chunk_limit] = chunks_offset_and_limit[chunk_idx];
            size_t chunk_end = chunk_offset + chunk_limit;
            ColumnPtr default_row = (default_path_type && !is_nullable_default && !default_path_type->isDefaultInsertTrivial())
                ? ColumnObject::createSingleDefaultRow(default_path_type)
                : nullptr;
            for (size_t i = chunk_offset; i != chunk_end; ++i)
            {
                for (const auto & [path, path_column] : all_paths)
                {
                    if (!default_path_type)
                    {
                        ColumnObject::serializePathAndValueIntoSharedData(shared_data_paths, assert_cast<ColumnString *>(shared_data_values), path, assert_cast<const ColumnDynamic &>(*path_column), i);
                    }
                    else if (is_nullable_default)
                    {
                        const auto & variant_column = assert_cast<const ColumnVariant &>(*path_column);
                        if (!variant_column.isNullAt(i))
                        {
                            shared_data_paths->insertData(path.data(), path.size());
                            shared_data_values->insertFrom(variant_column.getVariantByGlobalDiscriminator(0), variant_column.offsetAt(i));
                        }
                    }
                    else if (default_row ? (path_column->compareAt(i, 0, *default_row, 1) != 0) : !path_column->isDefaultAt(i))
                    {
                        shared_data_paths->insertData(path.data(), path.size());
                        shared_data_values->insertFrom(*path_column, i);
                    }
                }
                shared_data_offsets->push_back(shared_data_paths->size());
            }
        }
    }
    else
    {
        /// If we add new serialization version in future and forget to implement something, better to get an exception instead of doing nothing.
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "deserializeBinaryBulkWithMultipleStreams is not implemented for shared data serialization version {}", serialization_version.value);
    }
}

size_t SerializationSubObjectSharedData::allocatedBytes() const
{
    return sizeof(*this) + paths_prefix.capacity();
}

}
