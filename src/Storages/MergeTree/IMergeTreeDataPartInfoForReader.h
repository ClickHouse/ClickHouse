#pragma once
#include <Compression/ICompressionCodec.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/ColumnsSubstreams.h>
#include <Storages/MergeTree/SecondaryIndexColumnTypes.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ColumnSize.h>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <base/types.h>

namespace DB
{

class IDataPartStorage;
using DataPartStoragePtr = std::shared_ptr<const IDataPartStorage>;

class IMergeTreeDataPart;

struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;

class MergeTreeIndexGranularity;
struct MergeTreePartInfo;
struct MergeTreePartition;
struct MergeTreeDataPartChecksums;
struct MergeTreeIndexGranularityInfo;
struct MergeTreePartMinMaxIndex;
using MergeTreePartMinMaxIndexPtr = std::shared_ptr<MergeTreePartMinMaxIndex>;

class ISerialization;
using SerializationPtr = std::shared_ptr<const ISerialization>;
class SerializationInfoByName;

class AlterConversions;
using AlterConversionsPtr = std::shared_ptr<const AlterConversions>;

struct SubcolumnStreams;
using SubcolumnStreamsPtr = std::shared_ptr<const SubcolumnStreams>;

using Index = Columns;
using IndexPtr = std::shared_ptr<const Index>;

/**
 * A class which contains all information about a data part that is required
 * in order to use MergeTreeDataPartReader's.
 * It is a separate interface and not a simple struct because
 * otherwise it will need to copy all the information which might not
 * be even used (for example, an IndexGranularity class object is quite heavy).
 */
/// Look up the column or subcolumn `column_name` of the table with columns `table_columns` among the columns
/// `part_columns` of a part, keeping the identity that the table gives the name. A name that the table declares
/// as a column in its own right is answered only by a column that the part stores under that name, and a subcolumn
/// of a table column only by the same subcolumn of the same column of the part - never by a same-named subcolumn
/// or dynamic path of another column. A column `a.size0` next to an `Array` column `a`, or a column `a.x` next to a
/// `JSON` column `a`, may be missing from a part (written with `skip_empty_columns_on_insert`, or before an older
/// version added the column), and it and its subcolumns are read from its default there rather than from the sizes
/// of `a` or the path `x` of `a`.
std::optional<NameAndTypePair> tryGetColumnOfPartForTable(
    const ColumnsDescription & part_columns, const String & column_name, const ColumnsDescription & table_columns);

class IMergeTreeDataPartInfoForReader : public WithContext
{
public:
    explicit IMergeTreeDataPartInfoForReader(ContextPtr context_) : WithContext(context_) {}

    virtual ~IMergeTreeDataPartInfoForReader() = default;

    [[nodiscard]] virtual bool isCompactPart() const = 0;

    [[nodiscard]] virtual bool isWidePart() const = 0;

    [[nodiscard]] virtual bool isProjectionPart() const = 0;

    [[nodiscard]] virtual bool hasLightweightDelete() const = 0;

    [[nodiscard]] virtual const String & getPartName() const = 0;

    [[nodiscard]] virtual const MergeTreePartInfo & getPartInfo() const = 0;

    [[nodiscard]] virtual const MergeTreePartition & getPartition() const = 0;

    [[nodiscard]] virtual Int64 getMinDataVersion() const = 0;

    [[nodiscard]] virtual Int64 getMaxDataVersion() const = 0;

    [[nodiscard]] virtual IndexPtr getIndexPtr() const = 0;

    /// Minmax index over the partition columns, or nullptr when the part does not carry it.
    [[nodiscard]] virtual MergeTreePartMinMaxIndexPtr getMinMaxIndex() const = 0;

    [[nodiscard]] virtual DataPartStoragePtr getDataPartStorage() const = 0;

    [[nodiscard]] virtual const NamesAndTypesList & getColumns() const = 0;

    [[nodiscard]] virtual const ColumnsDescription & getColumnsDescription() const = 0;

    [[nodiscard]] virtual const ColumnsDescription & getColumnsDescriptionWithCollectedNested() const = 0;

    [[nodiscard]] virtual const ColumnsSubstreams & getColumnsSubstreams() const = 0;

    [[nodiscard]] virtual std::optional<size_t> getColumnPosition(const String & column_name) const = 0;

    /// Look up a (sub)column present in the part, if any.
    [[nodiscard]] virtual std::optional<NameAndTypePair> tryGetColumn(const String & column_name) const = 0;

    /// Like `tryGetColumn`, but a name that `table_columns` declares as a column in its own right is answered
    /// only by a column that the part stores under that name, never by a same-named subcolumn of another column.
    /// See `IMergeTreeDataPart::tryGetColumnForTable`.
    [[nodiscard]] std::optional<NameAndTypePair> tryGetColumnForTable(const String & column_name, const ColumnsDescription & table_columns) const
    {
        return tryGetColumnOfPartForTable(getColumnsDescription(), column_name, table_columns);
    }

    [[nodiscard]] virtual bool isSystemColumnInvalidated(const String & column_name) const = 0;

    [[nodiscard]] virtual String getColumnNameWithMinimumCompressedSize(const NamesAndTypesList & available_columns) const = 0;

    /// Name of the parent part when this is a projection part, empty otherwise.
    /// Used by the read pool/select processor to build a qualified part name.
    [[nodiscard]] virtual String getParentPartName() const = 0;

    /// Per-column on-disk sizes, used for read-task sizing and the block size predictor.
    /// A borrowed part (stateless worker) has no size information: the scalar getters return zero
    /// (size predictor falls back to a default estimate) and `getColumnSizes` returns null. The map is
    /// returned by shared pointer, not by value, so hot callers (e.g. the per-block dataflow-statistics
    /// callback) reuse the part's cached map instead of copying it on every block.
    [[nodiscard]] virtual ColumnSize getColumnSize(const String & column_name) const = 0;
    [[nodiscard]] virtual std::shared_ptr<const std::unordered_map<String, ColumnSize>> getColumnSizes() const = 0;
    /// The codec the part was written with, before any per-column `CODEC` override.
    [[nodiscard]] virtual CompressionCodecPtr getDefaultCompressionCodec() const = 0;
    [[nodiscard]] virtual ColumnSize getSubcolumnSize(const String & subcolumn_name) const = 0;
    /// The streams of a subcolumn if the part has them cached; never lists them.
    [[nodiscard]] virtual SubcolumnStreamsPtr tryGetCachedSubcolumnStreams(const String & /*subcolumn_name*/) const { return nullptr; }

    /// MergeTree settings governing how the part is read.
    [[nodiscard]] virtual MergeTreeSettingsPtr getStorageSettings() const = 0;

    /// The underlying concrete data part, or nullptr for a borrowed part (stateless worker).
    /// Only for the few coordinator-only features (patches, projections, index-read-tasks)
    /// that are never exercised on the stateless-worker read path. Hot-path/both-paths code
    /// must use the abstraction accessors above, not this.
    [[nodiscard]] virtual std::shared_ptr<const IMergeTreeDataPart> getDataPart() const = 0;

    [[nodiscard]] virtual const MergeTreeDataPartChecksums & getChecksums() const = 0;

    /// See IMergeTreeDataPart::registerMarkCacheKey.
    virtual void registerMarkCacheKey(UInt128 key) const = 0;

    [[nodiscard]] virtual const SecondaryIndexColumnTypes & getSecondaryIndexColumnTypes() const = 0;

    [[nodiscard]] virtual AlterConversionsPtr getAlterConversions() const = 0;

    [[nodiscard]] virtual size_t getMarksCount() const = 0;

    [[nodiscard]] virtual size_t getFileSizeOrZero(const std::string & file_name) const = 0;

    [[nodiscard]] virtual const MergeTreeIndexGranularityInfo & getIndexGranularityInfo() const = 0;

    [[nodiscard]] virtual const MergeTreeIndexGranularity & getIndexGranularity() const = 0;

    [[nodiscard]] virtual SerializationPtr getSerialization(const NameAndTypePair & column) const = 0;

    [[nodiscard]] virtual SerializationPtr tryGetSerialization(const String & column_name) const = 0;

    /// A static subcolumn's serialization from the part. Defaults to nothing, so an implementation that
    /// does not provide it resolves subcolumns against the column's serialization instead.
    [[nodiscard]] virtual SerializationPtr tryGetSubcolumnSerialization(const String & /*column_name*/, const String & /*subcolumn_name*/) const { return nullptr; }

    [[nodiscard]] virtual const SerializationInfoByName & getSerializationInfos() const = 0;

    [[nodiscard]] virtual String getTableName() const = 0;

    [[nodiscard]] virtual UUID getTableUUID() const { return UUIDHelpers::Nil; }

    /// See `IMergeTreeDataPart::getCacheKeySuffix`.
    [[nodiscard]] virtual String getCacheKeySuffix() const { return {}; }

    /// The part name under which `QueryConditionCache` stores the entries of the part, the same as
    /// `IMergeTreeDataPart::getNameForQueryConditionCache`. It is made of what every reader has: a reader of a
    /// part that is not loaded in this server (`getDataPart` returns null) records into the cache as well.
    [[nodiscard]] String getNameForQueryConditionCache() const
    {
        String res = isProjectionPart() ? getParentPartName() + ":" + getPartName() : getPartName();
        return res + getCacheKeySuffix();
    }

    virtual void reportBroken() = 0;

    [[nodiscard]] virtual size_t getRowCount() const = 0;
};

using MergeTreeDataPartInfoForReaderPtr = std::shared_ptr<IMergeTreeDataPartInfoForReader>;

}
