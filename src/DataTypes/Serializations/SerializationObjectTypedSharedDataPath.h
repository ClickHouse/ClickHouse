#pragma once

#include <DataTypes/Serializations/SerializationObjectTypedSharedData.h>
#include <DataTypes/Serializations/SerializationWrapper.h>

namespace DB
{

/// Serialization of one SHARED typed path of Object, or of a subcolumn of it, read from the typed shared data of a
/// part. The prefix registers the path in the structure state shared by the readers of the column. Over the regions of
/// a part with the layout REGIONS the path or the subcolumn is read like a column of a Wide part, by its own
/// serialization over the regions of its substreams; otherwise the data call takes the call's rows of the path from the
/// substreams cache or, as the first reader of the plain layout in the call, decodes every path read from it
/// (SerializationObjectTypedSharedData::deserializePlainLayoutPaths), and a subcolumn is extracted from the decoded path.
/// In a part with the layout SEPARATE the nested serialization reads the path, or its subcolumn, from the path's own
/// streams.
class SerializationObjectTypedSharedDataPath final : public SerializationWrapper
{
private:
    SerializationObjectTypedSharedDataPath(
        const SerializationPtr & nested_,
        const SerializationObjectTypedSharedData::SharedTypedPath & path_,
        size_t path_index_,
        size_t num_paths_,
        const String & subcolumn_name_,
        size_t subcolumn_array_level_);

public:
    static UInt128 getHash(
        const SerializationPtr & nested_,
        const SerializationObjectTypedSharedData::SharedTypedPath & path_,
        size_t path_index_,
        size_t num_paths_,
        const String & subcolumn_name_,
        size_t subcolumn_array_level_);

    static SerializationPtr create(
        const SerializationPtr & nested_,
        const SerializationObjectTypedSharedData::SharedTypedPath & path_,
        size_t path_index_,
        size_t num_paths_,
        const String & subcolumn_name_,
        size_t subcolumn_array_level_);

    size_t allocatedBytes() const override;
    bool supportsPooling() const override { return SerializationWrapper::supportsPooling() && path.serialization->supportsPooling(); }

    void enumerateStreams(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column, SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

private:
    /// The whole path, which is what the typed shared data stores; a subcolumn is extracted from it.
    SerializationObjectTypedSharedData::SharedTypedPath path;
    /// Position of the path among the shared typed paths sorted by name, and their number.
    size_t path_index;
    size_t num_paths;
    /// Empty when the whole path is read.
    String subcolumn_name;
    /// The path's, or the subcolumn's resolved from the path type alone, which reads it over the regions.
    DataTypePtr read_type;
    SerializationPtr read_serialization;
    /// The array level the name was resolved at, which `sizeN` in it counts from.
    size_t subcolumn_array_level;
};

}
