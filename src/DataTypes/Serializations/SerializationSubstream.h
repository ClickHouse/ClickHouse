#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <base/types.h>

#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <vector>

/// The parts of ISerialization that IDataType.h needs. ISerialization.h includes this header and keeps the
/// original nested names (ISerialization::Substream, ISerialization::Kind, ...) as member aliases.

namespace DB
{

class IDataType;
class ISerialization;
using SerializationPtr = std::shared_ptr<const ISerialization>;
class SerializationInfo;
using SerializationInfoPtr = std::shared_ptr<const SerializationInfo>;
using SerializationInfoMutablePtr = std::shared_ptr<SerializationInfo>;

/// ISerialization::DeserializeBinaryBulkState and ISerialization::ISubcolumnCreator, defined in ISerialization.h.
struct SerializationDeserializeBinaryBulkState;
using SerializationDeserializeBinaryBulkStatePtr = std::shared_ptr<SerializationDeserializeBinaryBulkState>;
struct ISerializationSubcolumnCreator;

enum class SerializationKind : UInt8
{
    DEFAULT = 0,
    SPARSE = 1,
    DETACHED = 2,
    REPLICATED = 3,
};

/// We can have multiple serialization kinds created over each other.
/// For example:
///  - Detached over Sparse over Default
///  - Detached over Replicated over Default
///  - etc
using SerializationKindStack = std::vector<SerializationKind>;

struct SerializationSubstreamData
{
    SerializationSubstreamData() = default;
    explicit SerializationSubstreamData(SerializationPtr serialization_)
        : serialization(std::move(serialization_))
    {
    }

    SerializationSubstreamData & withType(DataTypePtr type_)
    {
        type = std::move(type_);
        return *this;
    }

    SerializationSubstreamData & withColumn(ColumnPtr column_)
    {
        column = std::move(column_);
        return *this;
    }

    SerializationSubstreamData & withSerializationInfo(SerializationInfoPtr serialization_info_)
    {
        serialization_info = std::move(serialization_info_);
        return *this;
    }

    SerializationSubstreamData & withDeserializeState(SerializationDeserializeBinaryBulkStatePtr deserialize_state_)
    {
        deserialize_state = std::move(deserialize_state_);
        return *this;
    }

    SerializationSubstreamData & withLazyColumnCreator(std::function<ColumnPtr()> lazy_column_creator_)
    {
        lazy_column_creator = std::move(lazy_column_creator_);
        return *this;
    }

    SerializationPtr serialization;
    DataTypePtr type;
    ColumnPtr column;
    SerializationInfoPtr serialization_info;

    /// For types with dynamic subcolumns deserialize state contains information
    /// about current dynamic structure. And this information can be useful
    /// when we call enumerateStreams after deserializeBinaryBulkStatePrefix
    /// to enumerate dynamic streams.
    SerializationDeserializeBinaryBulkStatePtr deserialize_state;

    /// When column is null, this optional creator can materialize it on demand.
    /// Used for derived subcolumns (e.g. String `.size`) whose data can be
    /// computed from a parent column without being stored separately.
    std::function<ColumnPtr()> lazy_column_creator;
};

struct SerializationSubstream
{
    enum Type
    {
        ArrayElements,
        ArraySizes,

        StringSizes,
        InlinedStringSizes,

        NullableElements,
        NullMap,
        SparseNullMap,

        TupleElement,
        NamedOffsets,
        NamedNullMap,

        DictionaryKeys,
        DictionaryKeysPrefix,
        DictionaryIndexes,

        SparseElements,
        SparseOffsets,

        ReplicatedElements,
        ReplicatedIndexes,

        DeprecatedObjectStructure,
        DeprecatedObjectData,

        VariantDiscriminators,
        VariantDiscriminatorsPrefix,
        NamedVariantDiscriminators,
        VariantOffsets,
        VariantElements,
        VariantElement,
        VariantElementNullMap,

        DynamicData,
        DynamicStructure,

        ObjectData,
        ObjectTypedPath,
        ObjectDynamicPath,
        ObjectSharedData,
        ObjectSharedDataStructure,
        ObjectSharedDataStructurePrefix,
        ObjectSharedDataStructureSuffix,
        ObjectSharedDataData,
        ObjectSharedDataSubstreams,
        ObjectSharedDataPathsMarks,
        ObjectSharedDataSubstreamsMarks,
        ObjectSharedDataPathsSubstreamsMetadata,
        ObjectSharedDataPathsInfos,
        ObjectSharedDataCopy,
        ObjectSharedDataCopySizes,
        ObjectSharedDataCopyPathsIndexes,
        ObjectSharedDataCopyValues,
        ObjectTypedSharedData,
        ObjectTypedSharedDataHeader,
        ObjectTypedSharedDataPathsData,
        ObjectTypedSharedDataPathsMarks,
        /// The regions of the paths' substreams and their marks slices (layout REGIONS), read through views.
        ObjectTypedSharedDataPathsRegionData,
        ObjectTypedSharedDataPathsRegionMarks,
        /// The SHARED typed paths of Object stored in the streams of ordinary typed paths, each behind ObjectTypedPath.
        ObjectTypedSharedDataPaths,
        /// A SHARED typed path of Object: the identity element of the resolved path, with no file of its own.
        ObjectTypedSharedDataPath,
        ObjectStructure,

        MapKeyValue,
        ObjectDistinctPaths,
        ObjectSubObject,
        ObjectCombinedPath,

        Bucket,
        MapBucketsInfo,
        MapBucketIndexes,

        QuantizedCodes,
        ProductQuantizationCodebook,

        Regular,
        StringLayout,
    };

    /// Types of substreams that can have arbitrary name.
    static constexpr bool isNamedType(Type type)
    {
        switch (type)
        {
            case StringSizes:
            case InlinedStringSizes:
            case TupleElement:
            case NamedOffsets:
            case NamedNullMap:
            case NamedVariantDiscriminators:
            case QuantizedCodes:
            case ProductQuantizationCodebook:
            case MapKeyValue:
            case ObjectDistinctPaths:
            case ObjectSubObject:
            case ObjectCombinedPath:
                return true;
            default:
                return false;
        }
    }

    Type type = Type::Regular;

    /// The name of a variant element type.
    String variant_element_name;

    /// Name of substream for a type for which `isNamedType` is true.
    String name_of_substream;

    /// Path name for Object type elements.
    String object_path_name;

    /// Index of a bucket in Object shared data serialization or Map serialization with buckets.
    size_t bucket = 0;

    /// When enumerating a shared stream, the serializer reports this subcolumn's share of its bytes.
    /// Before a write, it can report just the incoming uncompressed bytes so the `Compact` writer
    /// can start a new block before a large substream.
    struct SizeHint
    {
        size_t compressed = 0;
        size_t uncompressed = 0;
    };
    std::optional<SizeHint> size_hint;

    /// For a stream living in a slice of a shared file, set by such a serialization on the element its path inside
    /// the slice starts with; the path is otherwise the stream's own. Defined in SubstreamView.h.
    struct StreamView;
    std::shared_ptr<const StreamView> view;

    /// Data for current substream.
    SerializationSubstreamData data;

    /// Creator of subcolumn for current substream.
    std::shared_ptr<const ISerializationSubcolumnCreator> creator = nullptr;

    /// Flag, that may help to traverse substream paths.
    mutable bool visited = false;

    SerializationSubstream() = default;
    SerializationSubstream(Type type_) : type(type_) {} /// NOLINT
    String toString() const;
};

struct SerializationSubstreamPath : public std::vector<SerializationSubstream>
{
    [[nodiscard]] String toString() const;
};

using SubstreamType = SerializationSubstream::Type;

}
