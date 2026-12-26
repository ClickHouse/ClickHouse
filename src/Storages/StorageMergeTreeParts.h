#pragma once
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>

namespace DB
{

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;


/// Reads a set of MergeTree data parts described explicitly (by path, type and mark ranges)
/// from a disk, without any of the table metadata that `MergeTree` normally keeps.
/// It is the storage behind the `mergeTreeParts` table function.
class StorageMergeTreeParts final : public IStorage, public WithContext
{
public:
    /// Persistent virtual columns of MergeTree parts.
    static VirtualColumnsDescription createVirtuals();

    struct ReadFromPartsInfo
    {
        struct ReadFromPart
        {
            MergeTreeDataPartType type;
            std::string relative_path;
            std::string partition_id;
            size_t marks_count = 0;
            bool has_lightweight_delete = false;
            MarkRanges ranges;
        };

        using ReadFromParts = std::vector<ReadFromPart>;

        ReadFromParts parts;
        /// Not created when there are no marks to read.
        DiskPtr disk;

        /// The `index_granularity_bytes` and `index_granularity` of the table that wrote the parts.
        /// A part with adaptive marks takes its granularity from the marks, but a part written with
        /// `index_granularity_bytes = 0` has none there, and `index_granularity` is the only source of it.
        size_t index_granularity_bytes = 0;
        size_t index_granularity = 8192;

        /// The `share_nested_offsets` of the table that wrote the parts: it decides the names of the
        /// offsets streams of a `Nested` column, so a part cannot be read without it.
        bool share_nested_offsets = true;

        /// The format version of the table that wrote the parts: `0` for a table created with the
        /// old syntax (`MergeTree(date, ...)`), whose part names have a layout of their own.
        MergeTreeDataFormatVersion format_version = MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING;

        /// The settings of the table that wrote the parts, as far as they are known here: the defaults
        /// with the carried settings applied. Everything that sizes reads by granularity must use these.
        [[nodiscard]] MergeTreeSettingsPtr buildStorageSettings() const;
    };

    StorageMergeTreeParts(
        const ReadFromPartsInfo & read_from_parts_info_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        ContextPtr context_);

    std::string getName() const override { return "MergeTreeParts"; }

    bool supportsPrewhere() const override { return true; }

    /// The subcolumns are read from the streams of the part, as for a table, and not extracted from the whole
    /// column in memory: some subcolumns exist only in the part (the codes of a `Quantized` codec).
    bool supportsSubcolumns() const override { return true; }

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

private:
    ReadFromPartsInfo read_from_parts_info;
};

}
