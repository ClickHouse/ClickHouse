#include <Core/ProtocolDefines.h>
#include <Core/Block.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/VarInt.h>
#include <Compression/CompressedWriteBuffer.h>
#include <DataTypes/Serializations/SerializationInfo.h>

#include <Formats/IndexForNativeFormat.h>
#include <Formats/MarkInCompressedFile.h>
#include <Formats/NativeWriter.h>
#include <Formats/FormatSettings.h>

#include <Common/typeid_cast.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}


namespace
{

ColumnPtr materializeObjectTypedPaths(const ColumnPtr & column)
{
    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        return ColumnReplicated::create(
            materializeObjectTypedPaths(replicated->getNestedColumn()),
            replicated->getIndexesColumn());
    }

    if (const auto * array = typeid_cast<const ColumnArray *>(column.get()))
    {
        auto nested = materializeObjectTypedPaths(array->getDataPtr());
        if (nested.get() == array->getDataPtr().get())
            return column;
        return ColumnArray::create(nested, array->getOffsetsPtr());
    }

    if (const auto * tuple = typeid_cast<const ColumnTuple *>(column.get()))
    {
        if (tuple->tupleSize() == 0)
            return column;

        auto columns = tuple->getColumnsCopy();
        bool changed = false;
        for (auto & element : columns)
        {
            auto materialized = materializeObjectTypedPaths(element);
            changed |= materialized.get() != element.get();
            element = std::move(materialized);
        }
        if (!changed)
            return column;
        return ColumnTuple::create(columns);
    }

    if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        auto nested = materializeObjectTypedPaths(nullable->getNestedColumnPtr());
        if (nested.get() == nullable->getNestedColumnPtr().get())
            return column;
        return ColumnNullable::create(nested, nullable->tryGetNullMapColumnPtr());
    }

    if (typeid_cast<const ColumnObject *>(column.get()))
        return recursiveRemoveSparse(column);

    return column;
}

/// Recursively strips `ColumnSparse` from any `Nullable` column (top-level or nested inside
/// `Tuple`, `Replicated`, `Const`, or another `Nullable`), while preserving sparse encoding
/// for non-Nullable sibling columns so peers below `DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION`
/// still receive dense `Nullable` streams and non-Nullable sparse streams remain compact.
ColumnPtr recursiveRemoveNullableSparse(const ColumnPtr & column)
{
    if (!column)
        return column;

    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        auto nested = recursiveRemoveNullableSparse(column_const->getDataColumnPtr());
        if (nested.get() == column_const->getDataColumnPtr().get())
            return column;
        return ColumnConst::create(std::move(nested), column_const->size());
    }

    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        auto nested = recursiveRemoveNullableSparse(column_replicated->getNestedColumn());
        if (nested.get() == column_replicated->getNestedColumn().get())
            return column;
        return ColumnReplicated::create(nested, column_replicated->getIndexesColumn());
    }

    if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(column.get()))
    {
        /// `getColumns` returns `WrappedPtr`s whose non-const `get` asserts unique ownership (`assumeMutableRef`),
        /// so iterate over a copy of immutable `ColumnPtr`s instead.
        Columns columns = column_tuple->getColumnsCopy();
        bool changed = false;
        for (auto & element : columns)
        {
            auto updated = recursiveRemoveNullableSparse(element);
            if (updated.get() != element.get())
            {
                element = std::move(updated);
                changed = true;
            }
        }
        if (changed)
            return ColumnTuple::create(columns);
        return column;
    }

    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        auto nested = recursiveRemoveNullableSparse(column_nullable->getNestedColumnPtr());
        if (nested.get() == column_nullable->getNestedColumnPtr().get())
            return column;
        return ColumnNullable::create(nested, column_nullable->tryGetNullMapColumnPtr());
    }

    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        if (isColumnNullable(column_sparse->getValuesColumn()))
            return recursiveRemoveNullableSparse(column_sparse->convertToFullColumnIfSparse());
        return column;
    }

    return column;
}

}

/// The newest revision check that writes through a type cache skip: those of `getSerializationAndColumn` and of the
/// `DateTime` time zone. A new check there goes into this list.
static constexpr UInt64 min_revision_with_type_cache = std::max<UInt64>({
    DBMS_MIN_REVISION_WITH_TIME_ZONE_PARAMETER_IN_DATETIME_DATA_TYPE,
    DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION,
    DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION,
    DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION,
    DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION});

NativeWriter::NativeWriter(WriteBuffer & ostr_, UInt64 client_revision_, SharedHeader header_)
    : NativeWriter(ostr_, client_revision_, std::move(header_), std::nullopt)
{
}

NativeWriter::NativeWriter(
    WriteBuffer & ostr_,
    UInt64 client_revision_,
    SharedHeader header_,
    std::optional<FormatSettings> format_settings_,
    bool remove_low_cardinality_,
    IndexForNativeFormat * index_,
    size_t initial_size_of_file_,
    NativeWriterTypeCache * type_cache_)
    : ostr(ostr_)
    , client_revision(client_revision_)
    , header(std::move(header_))
    , index(index_)
    , initial_size_of_file(initial_size_of_file_)
    , remove_low_cardinality(remove_low_cardinality_)
    , format_settings(format_settings_ ? std::make_shared<const FormatSettings>(std::move(*format_settings_)) : nullptr)
    , type_cache(type_cache_)
{
    /// The map keeps what one revision writes. These settings change the type name or the serialization.
    if (type_cache)
    {
        if (remove_low_cardinality || client_revision < min_revision_with_type_cache
            || (format_settings && format_settings->native.encode_types_in_binary_format)
            || (type_cache->revision != 0 && type_cache->revision != client_revision))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "NativeWriter got a type cache with revision {} or with settings that change the types it writes (the map was made at "
                "revision {})",
                client_revision, type_cache->revision);
        type_cache->revision = client_revision;
    }

    if (index)
    {
        ostr_concrete = typeid_cast<CompressedWriteBuffer *>(&ostr);
        if (!ostr_concrete)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "When need to write index for NativeWriter, ostr must be CompressedWriteBuffer.");
    }
}


void NativeWriter::flush()
{
    ostr.next();
}

/*static*/ void NativeWriter::writeData(
    const ISerialization & serialization,
    const ColumnPtr & column,
    WriteBuffer & ostr,
    const FormatSettings * format_settings,
    UInt64 offset,
    UInt64 limit,
    UInt64 client_revision)
{
    /** If there are columns-constants - then we materialize them.
      * (Since the data type does not know how to serialize / deserialize constants.)
      * The same for compressed columns in-memory.
      */
    ColumnPtr full_column = column->convertToFullColumnIfConst()->decompress();

    ISerialization::SerializeBinaryBulkSettings settings;
    settings.getter = [&ostr](const ISerialization::SubstreamPath &) -> WriteBuffer * { return &ostr; };
    settings.position_independent_encoding = false;
    settings.low_cardinality_max_dictionary_size = 0;
    settings.native_format = true;
    settings.format_settings = format_settings;
    if (client_revision < DBMS_MIN_REVISION_WITH_V2_DYNAMIC_AND_JSON_SERIALIZATION)
    {
        settings.dynamic_serialization_version = MergeTreeDynamicSerializationVersion::V1;
        settings.object_serialization_version = MergeTreeObjectSerializationVersion::V1;
    }
    else
    {
        settings.dynamic_serialization_version = MergeTreeDynamicSerializationVersion::V2;
        settings.object_serialization_version = MergeTreeObjectSerializationVersion::V2;
    }

    ISerialization::SerializeBinaryBulkStatePtr state;
    serialization.serializeBinaryBulkStatePrefix(*full_column, settings, state);
    serialization.serializeBinaryBulkWithMultipleStreams(*full_column, offset, limit, settings, state);
    serialization.serializeBinaryBulkStateSuffix(settings, state);
}

std::tuple<SerializationPtr, SerializationInfoPtr, ColumnPtr> NativeWriter::getSerializationAndColumn(UInt64 client_revision, const ColumnWithTypeAndName & column)
{
    ColumnPtr result_column = column.column->convertToFullColumnIfConst()->decompress();
    if (client_revision < DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION)
        result_column = result_column->convertToFullColumnIfReplicated();

    if (client_revision >= DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION)
    {
        if (client_revision < DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION)
            result_column = recursiveRemoveSparse(result_column);
        if (client_revision < DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION)
            result_column = recursiveRemoveNullableSparse(result_column);

        /// Typed paths in `JSON` are materialized because the `Native` wire format has no
        /// recursive serialization-info entry for them.
        result_column = materializeObjectTypedPaths(result_column);

        auto info = column.type->getSerializationInfo(*result_column, getSerializationInfoSettings(client_revision));
        return {column.type->getSerialization(*info), info, result_column};
    }

    return {column.type->getDefaultSerialization(), nullptr, removeSpecialRepresentations(result_column)};
}

SerializationInfoSettings NativeWriter::getSerializationInfoSettings(UInt64 client_revision)
{
    /// The size-stream String layout and the compact null map follow the peer revision and need no per-column wire marker.
    auto settings = SerializationInfoSettings::enableAllSupportedSerializations(
        client_revision >= DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION,
        client_revision >= DBMS_MIN_REVISION_WITH_COMPACT_NULL_MAP_SERIALIZATION);
    if (client_revision < DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION)
        settings.nullable_serialization_version = MergeTreeNullableSerializationVersion::BASIC;
    return settings;
}

NativeWriterTypeCache::Entry & NativeWriter::getCachedType(const DataTypePtr & type)
{
    if (auto it = type_cache->entries.find(type.get()); it != type_cache->entries.end())
        return it->second;
    NativeWriterTypeCache::Entry entry;
    entry.source = type;
    entry.type = type;
    setAggregateFunctionStateVersions(entry.type, client_revision);
    entry.name = entry.type->getName();
    return type_cache->entries.emplace(type.get(), std::move(entry)).first->second;
}

SerializationPtr NativeWriter::getCachedSerialization(NativeWriterTypeCache::Entry & entry, const SerializationInfo & info)
{
    WriteBufferFromOwnString kinds;
    info.serialializeKindStackBinary(kinds);
    for (const auto & cached : entry.serializations)
        if (cached.kinds == kinds.str())
            return cached.serialization;
    SerializationPtr serialization = entry.type->getSerialization(info);
    if (entry.serializations.size() < NativeWriterTypeCache::max_serializations_per_type)
        entry.serializations.push_back({.kinds = kinds.str(), .serialization = serialization});
    return serialization;
}

void NativeWriter::setAggregateFunctionStateVersions(DataTypePtr & type, UInt64 client_revision)
{
    bool include_version = client_revision >= DBMS_MIN_REVISION_WITH_AGGREGATE_FUNCTIONS_VERSIONING;
    setVersionToAggregateFunctions(type, /* if_empty= */ client_revision == 0, include_version ? std::optional<size_t>(client_revision) : std::nullopt);
}

size_t NativeWriter::write(const Block & block)
{
    size_t written_before = ostr.count();

    /// Additional information about the block.
    if (client_revision > 0)
        block.info.write(ostr, client_revision);

    block.checkNumberOfRows();

    /// Dimensions
    size_t columns = block.columns();
    size_t rows = block.rows();

    /// A block with no columns can still carry rows. A receiver below the revision rejects such a block,
    /// and sending zero rows instead would lose them.
    if (columns == 0 && rows > 0 && client_revision < DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot write {} rows that carry no columns at protocol revision {}: it requires revision {}",
            rows,
            client_revision,
            DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT);

    writeVarUInt(columns, ostr);
    writeVarUInt(rows, ostr);

    /** The index has the same structure as the data stream.
      * But instead of column values, it contains a mark that points to the location in the data file where this part of the column is located.
      */
    IndexOfBlockForNativeFormat index_block;
    if (index)
    {
        index_block.num_columns = columns;
        index_block.num_rows = rows;
        index_block.columns.resize(columns);
    }

    /// Remove unreferenced data from replicated columns before serialization.
    Columns compacted_columns = block.getColumns();
    compactReplicatedColumns(compacted_columns);

    for (size_t i = 0; i < columns; ++i)
    {
        /// For the index.
        MarkInCompressedFile mark{0, 0};

        if (index)
        {
            ostr_concrete->next();  /// Finish compressed block.
            mark.offset_in_compressed_file = initial_size_of_file + ostr_concrete->getCompressedBytes();
            mark.offset_in_decompressed_block = ostr_concrete->getRemainingBytes();
        }

        auto column = block.safeGetByPosition(i);
        column.column = compacted_columns[i];

        /// Send data to old clients without low cardinality type.
        if (remove_low_cardinality || (client_revision && client_revision < DBMS_MIN_REVISION_WITH_LOW_CARDINALITY_TYPE))
        {
            column.column = recursiveRemoveLowCardinality(column.column);
            column.type = recursiveRemoveLowCardinality(column.type);
        }

        /// Name
        writeStringBinary(column.name, ostr);

        /// The state version of a versioned aggregate function on the wire is derived from the
        /// negotiated revision, and the receiver derives it the same way. It must not be taken from a
        /// version pinned on the local type - a table attached from metadata that predates versioning
        /// has its columns pinned to version 0, and version 0 is not printed in the type name, so the
        /// receiver would see no version at all and read the payload with its own, higher version.
        /// Re-serializing loses nothing: the states are kept in memory in a version-independent form.
        ///
        /// Revision 0 means there is no peer to negotiate with: the block goes to a self-describing
        /// stream that is read back by whoever wrote it (`StripeLog` data, `Set`/`Join` backups, a
        /// `Native` format file). Here the version must be taken from the type: the reader derives
        /// nothing from a revision and trusts the type name in the stream, so a version pinned on a
        /// stored column (`pinCurrentStateVersionToAggregateFunctions`) has to survive, or the state
        /// would silently degrade to version 0 on every round trip through local persistence.
        NativeWriterTypeCache::Entry * cached_type = type_cache ? &getCachedType(column.type) : nullptr;
        if (cached_type)
            column.type = cached_type->type;
        else
            setAggregateFunctionStateVersions(column.type, client_revision);

        /// Type
        if (format_settings && format_settings->native.encode_types_in_binary_format)
        {
            encodeDataType(column.type, ostr);
        }
        else if (cached_type)
        {
            writeStringBinary(cached_type->name, ostr);
        }
        else
        {
            String type_name = column.type->getName();

            /// For compatibility, we will not send explicit timezone parameter in DateTime data type
            ///  to older clients, that cannot understand it.
            if (client_revision < DBMS_MIN_REVISION_WITH_TIME_ZONE_PARAMETER_IN_DATETIME_DATA_TYPE
                && startsWith(type_name, "DateTime("))
                type_name = "DateTime";

            writeStringBinary(type_name, ostr);
        }

        /// Serialization. Dynamic, if client supports it.
        SerializationPtr serialization;
        {
            SerializationInfoPtr info;
            if (cached_type)
            {
                /// Typed paths in `JSON` are materialized, as in `getSerializationAndColumn`. The column is
                /// made full first, as `writeData` does: a constant or compressed column hides the `JSON`
                /// column, so its typed paths would stay sparse and the kinds would not match the data.
                column.column = materializeObjectTypedPaths(column.column->convertToFullColumnIfConst()->decompress());
                info = column.type->getSerializationInfo(*column.column, getSerializationInfoSettings(client_revision));
                serialization = getCachedSerialization(*cached_type, *info);
            }
            else
            {
                std::tie(serialization, info, column.column) = getSerializationAndColumn(client_revision, column);
            }
            if (info)
            {
                writeBinary(static_cast<UInt8>(info->hasCustomSerialization()), ostr);
                if (info->hasCustomSerialization())
                    info->serialializeKindStackBinary(ostr);
            }
        }

        /// Data
        if (rows)    /// Zero items of data is always represented as zero number of bytes.
            writeData(*serialization, column.column, ostr, format_settings.get(), 0, 0, client_revision);

        if (index)
        {
            index_block.columns[i].name = column.name;
            index_block.columns[i].type = column.type->getName();
            index_block.columns[i].location.offset_in_compressed_file = mark.offset_in_compressed_file;
            index_block.columns[i].location.offset_in_decompressed_block = mark.offset_in_decompressed_block;
        }
    }

    if (index)
        index->blocks.emplace_back(std::move(index_block));

    size_t written_after = ostr.count();
    size_t written_size = written_after - written_before;
    return written_size;
}
}
