#pragma once

#include <Columns/ColumnObject.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/Serializations/SerializationObjectSharedData.h>
#include <DataTypes/Serializations/SerializationObjectTypedSharedData.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>

#include <list>

namespace DB
{

class SerializationObjectDynamicPath;
class SerializationSubObject;
class SerializationObjectDistinctPaths;

/// Class for binary serialization/deserialization of an Object type (currently only JSON).
class SerializationObject : public ISerialization
{
public:
    /// Serialization can change in future. Let's introduce serialization version.
    struct SerializationVersion
    {
        enum Value
        {
            /// V1 serialization:
            /// - ObjectStructure stream:
            ///     <max_dynamic_paths parameter>
            ///     <actual number of dynamic paths>
            ///     <sorted list of dynamic paths>
            ///     <statistics with number of non-null values for dynamic paths> (only in MergeTree serialization)
            ///     <statistics with number of non-null values for some paths in shared data> (only in MergeTree serialization)
            /// - ObjectData stream:
            ///   - ObjectTypedPath stream for each column in typed paths
            ///   - ObjectDynamicPath stream for each column in dynamic paths
            ///   - ObjectSharedData stream shared data column.
            V1 = 0,
            /// V2 serialization: the same as V1 but without max_dynamic_paths parameter in ObjectStructure stream.
            V2 = 2,
            /// V3 serialization: the same as V2 but with 2 additions:
            ///   - additional information about shared data serialization version that goes after list of dynamic paths.
            ///   - additional bool flag before statistics that indicates if there are any statistics serialized.
            V3 = 4,

            /// Serializations used only in Native format:
            /// String serialization:
            ///  - ObjectData stream with single String column containing serialized JSON.
            STRING = 1,
            /// FLATTENED serialization:
            /// - ObjectStructure stream:
            ///     <list of all paths stored in Object column (except typed paths)>
            /// - ObjectData stream:
            ///   - ObjectTypedPath stream for each column in typed paths
            ///   - ObjectDynamicPath stream for each column in dynamic paths and flattened shared data
            /// This serialization is used in Native format only for easier support for Object type in clients.
            FLATTENED = 3,
        };

        Value value;

        static void checkVersion(UInt64 version);
        /// Each version is written into one channel only, so reading data of the other channel means the data is corrupted.
        static void checkVersion(UInt64 version, bool native_format);

        explicit SerializationVersion(UInt64 version);
        explicit SerializationVersion(MergeTreeObjectSerializationVersion version);
        explicit SerializationVersion(Value value_) : value(value_) {}
    };

    SerializationObject(
        const DataTypeObject::TypedPathsMap & typed_paths_types_,
        const std::unordered_map<String, SerializationPtr> & typed_paths_serializations_,
        const std::unordered_set<String> & shared_typed_paths_,
        const std::unordered_set<String> & paths_to_skip_,
        const std::vector<String> & path_regexps_to_skip_,
        const DataTypePtr & dynamic_type_,
        const SerializationPtr & dynamic_serialization_,
        const DataTypePtr & default_path_type_ = nullptr);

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

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;

    /// Callback used by `CAST(... AS JSON(...))` to serialize each path's value with destination-aware settings.
    /// For binary-encoded shared data of plain `JSON`, `val_col` is nullptr and `shared_binary_value` holds the encoded bytes.
    using PathValueJSONSerializer = std::function<void(
        std::string_view path,
        const DataTypePtr & val_type,
        const IColumn * val_col,
        size_t val_row,
        std::string_view shared_binary_value,
        WriteBuffer & ostr)>;

    virtual void serializeTextJSONWithValueCallback(
        const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings,
        const PathValueJSONSerializer & /*value_serializer*/) const
    {
        serializeTextJSON(column, row_num, ostr, settings);
    }

    virtual void deserializeObject(IColumn & column, std::string_view object, const FormatSettings & settings) const = 0;

    static void restoreColumnObject(ColumnObject & column_object, size_t prev_size);

    const SerializationPtr & getDynamicPathSerialization() const { return dynamic_serialization; }
    const std::unordered_map<String, SerializationPtr> & getTypedPathsSerializations() const { return typed_paths_serializations; }
    /// The typed paths declared SHARED, sorted by name, with their types and serializations.
    const SerializationObjectTypedSharedData::SharedTypedPaths & getSharedTypedPaths() const { return shared_typed_paths; }

    static void updateMaxDynamicPathsLimitIfNeeded(IColumn & column, const FormatSettings & format_settings);

private:
    friend SerializationObjectDynamicPath;
    friend SerializationSubObject;
    friend SerializationObjectDistinctPaths;

    /// State of an Object structure. Can be also used during deserializing of Object subcolumns.
    struct DeserializeBinaryBulkStateObjectStructure : public ISerialization::DeserializeBinaryBulkState
    {
        SerializationVersion serialization_version;
        std::shared_ptr<VectorWithMemoryTracking<String>> sorted_dynamic_paths; /// Use shared_ptr to avoid copying during state clone.
        std::unordered_set<std::string_view> dynamic_paths;
        SerializationObjectSharedData::SerializationVersion shared_data_serialization_version;
        size_t shared_data_buckets = 1;
        /// Paths statistics. Map (dynamic path) -> (number of non-null values in this path).
        ColumnObject::StatisticsPtr statistics;

        /// For flattened serialization only.
        VectorWithMemoryTracking<String> flattened_paths;

        explicit DeserializeBinaryBulkStateObjectStructure(UInt64 serialization_version_)
            : serialization_version(serialization_version_)
            , shared_data_serialization_version(SerializationObjectSharedData::SerializationVersion::MAP)
        {
        }

        DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext &) const override
        {
            return std::make_shared<DeserializeBinaryBulkStateObjectStructure>(*this);
        }
    };

    static DeserializeBinaryBulkStatePtr deserializeObjectStructureStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        SubstreamsDeserializeStatesCache * cache);

protected:
    bool shouldSkipPath(const String & path) const;

    DataTypeObject::TypedPathsMap typed_paths_types;
    std::unordered_map<String, SerializationPtr> typed_paths_serializations;
    std::unordered_set<String> paths_to_skip;
    std::vector<String> sorted_paths_to_skip;
    std::list<re2::RE2> path_regexps_to_skip;
    DataTypePtr dynamic_type;
    SerializationPtr dynamic_serialization;
    /// Default type of all non-typed paths (`JSON(DEFAULT PATH TYPE T)`), nullptr if not specified.
    DataTypePtr default_path_type;
    bool is_nullable_default_path_type = false;
    DataTypePtr default_path_values_type;
    SerializationPtr default_path_serialization;
    SerializationPtr default_path_values_serialization;

private:
    void checkPathIsNotTyped(const String & path, bool native_format) const;

    /// Inside data parts the shared typed paths are serialized by typed_shared_data_serialization, outside like any typed path.
    const std::vector<String> & getTypedPathsToSerialize(bool use_typed_shared_data) const
    {
        return use_typed_shared_data ? sorted_own_typed_paths : sorted_typed_paths;
    }

    std::vector<String> sorted_typed_paths;
    std::vector<String> sorted_own_typed_paths;
    SerializationObjectTypedSharedData::SharedTypedPaths shared_typed_paths;
    SerializationPtr typed_shared_data_serialization;
};

}
