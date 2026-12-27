#pragma once

#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationWrapper.h>

namespace DB
{

/// Serialization wrapper for reading a single key's value (`m.key_<k>`) or presence (`m.exists_<k>`)
/// from a Map column as a subcolumn. In the bucketed Map format, this class determines which bucket
/// the requested key belongs to (via `getBucketForKey`), reads only that single bucket,
/// and extracts the value (or 0/1 existence flag without reading values when `exists_only` is set)
/// for the matching key from the deserialized data.
/// This avoids reading all buckets when only one key is needed.
/// A key with a float zero (the other zero can be in another bucket) or with a `JSON` or `Dynamic` value (older versions
/// put it into a bucket by another hash) is the exception: `read_whole_map` reads all buckets, as for the BASIC format
/// (still skipping values when `exists_only` is set).
/// Serialization (writing) is not supported because subcolumns are read-only.
class SerializationMapKeyValue final : public SerializationWrapper
{
private:
    SerializationMapKeyValue(
        const SerializationPtr & value_serialization_,
        const SerializationPtr & map_nested_serialization_,
        MergeTreeMapSerializationVersion serialization_version_,
        ColumnPtr key_,
        const DataTypePtr & nested_type_,
        bool read_whole_map_,
        bool exists_only_);

public:
    static SerializationPtr create(
        const SerializationPtr & value_serialization_,
        const SerializationPtr & map_nested_serialization_,
        MergeTreeMapSerializationVersion serialization_version_,
        ColumnPtr key_,
        const DataTypePtr & nested_type_,
        bool read_whole_map_,
        bool exists_only_ = false);

    /// Does not support pooling because it stores runtime data (ColumnPtr key).
    bool supportsPooling() const override { return false; }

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
    /// The serialization of the nested Map structure: `Array(Tuple(key_type, value_type))` (or the whole Map
    /// when `read_whole_map` is set) for `key_<k>`, or `Array(key_type)` for `exists_<k>`. Used internally
    /// for reading Map data from disk.
    SerializationPtr map_nested_serialization;
    MergeTreeMapSerializationVersion serialization_version;
    /// The key value to look up (e.g. the literal from `map['key']` or `mapContains(map, 'key')`).
    ColumnPtr key;
    /// The type read by `map_nested_serialization`: `Array(Tuple(K, V))` / `Map(K, V)` for `key_<k>`,
    /// or `Array(K)` for `exists_<k>`.
    DataTypePtr nested_type;
    /// Read all buckets instead of the bucket of the key.
    bool read_whole_map;
    /// Return a `UInt8` presence flag (reading only offsets and keys, skipping values).
    bool exists_only;
};

}
