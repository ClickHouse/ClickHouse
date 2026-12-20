#include <DataTypes/Serializations/SerializationMapKeyValue.h>
#include <DataTypes/Serializations/SerializationMap.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int NOT_IMPLEMENTED;
}

SerializationMapKeyValue::SerializationMapKeyValue(
    const SerializationPtr & value_serialization_,
    const SerializationPtr & map_nested_serialization_,
    MergeTreeMapSerializationVersion serialization_version_,
    ColumnPtr key_,
    const DataTypePtr & nested_type_,
    bool read_whole_map_,
    bool exists_only_)
    : SerializationWrapper(value_serialization_)
    , map_nested_serialization(map_nested_serialization_)
    , serialization_version(serialization_version_)
    , key(std::move(key_))
    , nested_type(nested_type_)
    , read_whole_map(read_whole_map_)
    , exists_only(exists_only_)
{
}

SerializationPtr SerializationMapKeyValue::create(
    const SerializationPtr & value_serialization_,
    const SerializationPtr & map_nested_serialization_,
    MergeTreeMapSerializationVersion serialization_version_,
    ColumnPtr key_,
    const DataTypePtr & nested_type_,
    bool read_whole_map_,
    bool exists_only_)
{
    return std::shared_ptr<ISerialization>(new SerializationMapKeyValue(
        value_serialization_, map_nested_serialization_, serialization_version_, std::move(key_), nested_type_, read_whole_map_, exists_only_));
}

/// Deserialization state for reading a single key's value or presence from a Map.
/// For WITH_BUCKETS format, reads only one bucket (the one containing the requested key), unless `read_whole_map` is set
/// (for `exists_only`, `read_whole_map` scans each bucket's keys directly without reading `bucket_indexes` or `values`).
struct DeserializeBinaryBulkStateMapKeyValue : public ISerialization::DeserializeBinaryBulkState
{
    /// The specific bucket that contains the requested key (determined by hashing the key).
    size_t bucket = 0;
    /// Nested deserialization state for BASIC, single-bucket, or whole-Map `key_<k>` reads.
    ISerialization::DeserializeBinaryBulkStatePtr nested_state;
    /// Per-bucket nested states for multi-bucket `exists_<k>` with `read_whole_map`.
    VectorWithMemoryTracking<ISerialization::DeserializeBinaryBulkStatePtr> bucket_states;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateMapKeyValue>(*this);
        new_state->nested_state = nested_state ? nested_state->clone(context) : nullptr;
        new_state->bucket_states.clear();
        new_state->bucket_states.reserve(bucket_states.size());
        for (const auto & bucket_state : bucket_states)
            new_state->bucket_states.push_back(bucket_state ? bucket_state->clone(context) : nullptr);
        return new_state;
    }
};

void SerializationMapKeyValue::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    const auto * map_key_value_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateMapKeyValue>(data.deserialize_state) : nullptr;

    /// Do not forward `data.serialization_info`: it belongs to the output subcolumn (`UInt8` / `V`), not `nested_type`.
    auto next_data = SubstreamData(map_nested_serialization)
        .withType(data.type ? nested_type : nullptr)
        .withColumn(data.column ? nested_type->createColumn() : nullptr)
        .withDeserializeState(map_key_value_state ? map_key_value_state->nested_state : nullptr);

    const bool read_all_buckets_exists = exists_only && read_whole_map && serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS;

    /// BASIC format has no bucketing, delegate directly. The same for whole-Map `key_<k>` reads.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC || (read_whole_map && !read_all_buckets_exists))
    {
        map_nested_serialization->enumerateStreams(settings, callback, next_data);
        return;
    }

    /// The shared buckets info stream.
    settings.path.push_back(Substream::MapBucketsInfo);
    callback(settings.path);
    settings.path.pop_back();

    /// Need deserialization state to know the bucket count / selected bucket.
    if (!map_key_value_state)
        return;

    if (read_all_buckets_exists)
    {
        /// Enumerate every bucket's keys stream directly (skipping `values` and `bucket_indexes`).
        for (size_t bucket = 0; bucket < map_key_value_state->bucket_states.size(); ++bucket)
        {
            settings.path.push_back(SubstreamType::Bucket);
            settings.path.back().bucket = bucket;
            next_data.deserialize_state = map_key_value_state->bucket_states[bucket];
            map_nested_serialization->enumerateStreams(settings, callback, next_data);
            settings.path.pop_back();
        }
        return;
    }

    /// Only enumerate the single bucket that contains the requested key.
    settings.path.push_back(SubstreamType::Bucket);
    settings.path.back().bucket = map_key_value_state->bucket;
    map_nested_serialization->enumerateStreams(settings, callback, next_data);
    settings.path.pop_back();
}

/// Serialization methods are not implemented because key-value subcolumns are read-only.
/// Writing always goes through `SerializationMap` which handles the full Map column.

void SerializationMapKeyValue::serializeBinaryBulkStatePrefix(
    const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationMapKeyValue");
}

void SerializationMapKeyValue::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationMapKeyValue");
}

void SerializationMapKeyValue::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationMapKeyValue");
}

void SerializationMapKeyValue::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    auto map_key_value_state = std::make_shared<DeserializeBinaryBulkStateMapKeyValue>();
    const bool read_all_buckets_exists = exists_only && read_whole_map && serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS;

    /// BASIC format has no bucketing, delegate directly. The same for whole-Map `key_<k>` reads.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC || (read_whole_map && !read_all_buckets_exists))
    {
        map_nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_key_value_state->nested_state, cache);
        state = std::move(map_key_value_state);
        return;
    }

    /// Read the bucket count from the shared buckets info stream.
    auto buckets_info_state = SerializationMap::deserializeBucketsInfoStatePrefix(settings, cache);
    const auto * buckets_info_state_concrete = checkAndGetState<SerializationMap::DeserializeBinaryBulkStateBucketsInfo>(buckets_info_state);

    if (read_all_buckets_exists)
    {
        map_key_value_state->bucket_states.resize(buckets_info_state_concrete->buckets);
        for (size_t bucket = 0; bucket < buckets_info_state_concrete->buckets; ++bucket)
        {
            settings.path.push_back(SubstreamType::Bucket);
            settings.path.back().bucket = bucket;
            map_nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_key_value_state->bucket_states[bucket], cache);
            settings.path.pop_back();
        }
        state = std::move(map_key_value_state);
        return;
    }

    map_key_value_state->bucket = SerializationMap::getBucketForKey(key, 0, buckets_info_state_concrete->buckets);

    /// Only initialize the nested state for the single bucket containing our key.
    settings.path.push_back(SubstreamType::Bucket);
    settings.path.back().bucket = map_key_value_state->bucket;
    map_nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_key_value_state->nested_state, cache);
    settings.path.pop_back();

    state = std::move(map_key_value_state);
}

void SerializationMapKeyValue::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    auto * map_key_value_state = checkAndGetState<DeserializeBinaryBulkStateMapKeyValue>(state);

    if (exists_only)
    {
        auto read_exists_at_current_path = [&](DeserializeBinaryBulkStatePtr & nested_state, std::optional<size_t> expected_rows, size_t bucket_idx) -> size_t
        {
            const bool or_into_existing = expected_rows.has_value();
            auto check_rows = [&](size_t rows)
            {
                if (expected_rows && rows != *expected_rows)
                    throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Bucket {} of a Map column has {} rows, but bucket 0 has {} rows",
                        bucket_idx, rows, *expected_rows);
            };

            /// Reuse the cached full nested Map column (`Array(Tuple(K, V))`) when `SerializationMap` or
            /// a `key_<k>` subcolumn already read this range.
            if (auto cached = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
            {
                check_rows(cached->second);
                const auto & cached_array = assert_cast<const ColumnArray &>(*cached->first);
                const auto & keys_column = assert_cast<const ColumnTuple &>(cached_array.getData()).getColumn(0);
                extractKeyExistsFromKeysArray(
                    keys_column, cached_array.getOffsets(), *key, column,
                    cached_array.size() - cached->second, cached_array.size(), or_into_existing);
                return cached->second;
            }

            /// Read only `size0` + `keys` (skipping `values` entirely). Do not store `Array(K)` at
            /// `settings.path`, which belongs to `Array(Tuple(K, V))`; the inner array/key serializations
            /// cache `size0` and `keys` individually for sibling `exists_<k>` and `key_<k>` reads.
            auto mutable_keys_array = nested_type->createColumn();
            map_nested_serialization->deserializeBinaryBulkWithMultipleStreams(*mutable_keys_array, limit, settings, nested_state, cache);
            const auto & keys_array = assert_cast<const ColumnArray &>(*mutable_keys_array);
            check_rows(keys_array.size());
            extractKeyExistsFromKeysArray(keys_array.getData(), keys_array.getOffsets(), *key, column, 0, keys_array.size(), or_into_existing);
            return keys_array.size();
        };

        if (serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS && read_whole_map)
        {
            std::optional<size_t> expected_rows;
            for (size_t bucket = 0; bucket < map_key_value_state->bucket_states.size(); ++bucket)
            {
                settings.path.push_back(SubstreamType::Bucket);
                settings.path.back().bucket = bucket;
                try
                {
                    size_t rows = read_exists_at_current_path(map_key_value_state->bucket_states[bucket], expected_rows, bucket);
                    if (!expected_rows)
                        expected_rows = rows;
                }
                catch (...)
                {
                    settings.path.pop_back();
                    throw;
                }
                settings.path.pop_back();
            }
            return;
        }

        const bool read_one_bucket = serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS;
        if (read_one_bucket)
        {
            settings.path.push_back(SubstreamType::Bucket);
            settings.path.back().bucket = map_key_value_state->bucket;
        }
        try
        {
            read_exists_at_current_path(map_key_value_state->nested_state, std::nullopt, 0);
        }
        catch (...)
        {
            if (read_one_bucket)
                settings.path.pop_back();
            throw;
        }
        if (read_one_bucket)
            settings.path.pop_back();
        return;
    }

    /// For the bucketed format, read only the bucket that contains our key, unless the whole Map is read.
    const bool read_one_bucket = serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS && !read_whole_map;
    if (read_one_bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = map_key_value_state->bucket;
    }

    ColumnPtr nested_column;
    size_t num_read_rows = 0;

    /// Reuse the nested Map column from the cache if SerializationMap or another key-value subcolumn already read this range.
    if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
    {
        std::tie(nested_column, num_read_rows) = *cached_column_with_num_read_rows;
    }
    /// Otherwise deserialize the whole nested Map and cache it for other key-value subcolumns.
    else
    {
        auto mutable_nested_column = nested_type->createColumn();
        map_nested_serialization->deserializeBinaryBulkWithMultipleStreams(*mutable_nested_column, limit, settings, map_key_value_state->nested_state, cache);
        num_read_rows = mutable_nested_column->size();
        nested_column = std::move(mutable_nested_column);
        if (read_whole_map)
            nested_column = assert_cast<const ColumnMap &>(*nested_column).getNestedColumnPtr();
        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, nested_column, num_read_rows);
    }

    /// Extract the value for the requested key from the deserialized Map data.
    extractKeyValueFromMap(*nested_column, *key, column, nested_column->size() - num_read_rows, nested_column->size());

    if (read_one_bucket)
        settings.path.pop_back();
}


}
