#include <DataTypes/Serializations/SerializationMapKeyValue.h>
#include <DataTypes/Serializations/SerializationMap.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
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
/// For WITH_BUCKETS format, reads only one bucket (the one containing the requested key), unless `read_whole_map` is set.
struct DeserializeBinaryBulkStateMapKeyValue : public ISerialization::DeserializeBinaryBulkState
{
    /// The specific bucket that contains the requested key (determined by hashing the key).
    size_t bucket = 0;
    /// Nested deserialization state for the selected bucket's sub-stream (or whole-Map / all-keys serialization).
    ISerialization::DeserializeBinaryBulkStatePtr nested_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateMapKeyValue>(*this);
        new_state->nested_state = nested_state ? nested_state->clone(context) : nullptr;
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

    /// BASIC format has no bucketing, delegate directly. The same when all buckets are read via `map_nested_serialization`.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC || read_whole_map)
    {
        map_nested_serialization->enumerateStreams(settings, callback, next_data);
        return;
    }

    /// The shared buckets info stream.
    settings.path.push_back(Substream::MapBucketsInfo);
    callback(settings.path);
    settings.path.pop_back();

    /// Need deserialization state to know which bucket the key belongs to.
    if (!map_key_value_state)
        return;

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

    /// BASIC format has no bucketing, delegate directly. The same when all buckets are read via `map_nested_serialization`.
    if (serialization_version == MergeTreeMapSerializationVersion::BASIC || read_whole_map)
    {
        map_nested_serialization->deserializeBinaryBulkStatePrefix(settings, map_key_value_state->nested_state, cache);
        state = std::move(map_key_value_state);
        return;
    }

    /// Read the bucket count and determine which bucket the requested key belongs to.
    auto buckets_info_state = SerializationMap::deserializeBucketsInfoStatePrefix(settings, cache);
    const auto * buckets_info_state_concrete = checkAndGetState<SerializationMap::DeserializeBinaryBulkStateBucketsInfo>(buckets_info_state);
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

    /// For the bucketed format, read only the bucket that contains our key, unless all buckets are read via `map_nested_serialization`.
    const bool read_one_bucket = serialization_version == MergeTreeMapSerializationVersion::WITH_BUCKETS && !read_whole_map;
    if (read_one_bucket)
    {
        settings.path.push_back(SubstreamType::Bucket);
        settings.path.back().bucket = map_key_value_state->bucket;
    }
    SCOPE_EXIT({
        if (read_one_bucket)
            settings.path.pop_back();
    });

    if (exists_only)
    {
        /// Reuse the cached full nested Map column (`Array(Tuple(K, V))`) when `SerializationMap` or
        /// a `key_<k>` subcolumn already read this range.
        if (auto cached = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
        {
            const auto & cached_array = assert_cast<const ColumnArray &>(*cached->first);
            const auto & keys_column = assert_cast<const ColumnTuple &>(cached_array.getData()).getColumn(0);
            extractKeyExistsFromKeysArray(
                keys_column, cached_array.getOffsets(), *key, column,
                cached_array.size() - cached->second, cached_array.size());
            return;
        }

        /// Read only `size0` + `keys` (skipping `values` entirely). Do not store `Array(K)` at
        /// `settings.path`, which belongs to `Array(Tuple(K, V))`; the inner array/key serializations
        /// cache `size0` and `keys` individually for sibling `exists_<k>` and `key_<k>` reads.
        auto mutable_keys_array = nested_type->createColumn();
        map_nested_serialization->deserializeBinaryBulkWithMultipleStreams(*mutable_keys_array, limit, settings, map_key_value_state->nested_state, cache);
        const auto & keys_array = assert_cast<const ColumnArray &>(*mutable_keys_array);
        extractKeyExistsFromKeysArray(keys_array.getData(), keys_array.getOffsets(), *key, column, 0, keys_array.size());
        return;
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
}


}
