#pragma once

#include <Storages/MutationCommands.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

struct StorageInMemoryMetadata;
class IMergeTreeDataPartInfoForReader;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;
struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// Alter conversions which should be applied on-fly for part.
/// Built from of the most recent mutation commands for part.
/// Now ALTER RENAME COLUMN, ALTER UPDATE and ALTER DELETE are applied.
/// Contains patch parts which should be applied for regular part.
class AlterConversions : private boost::noncopyable
{
public:
    AlterConversions() = default;

    AlterConversions(
        const MutationCommands & mutation_commands_,
        const PatchPartsForReader & patch_parts_,
        const ContextPtr & context,
        bool is_patch_part_ = false);

    struct RenamePair
    {
        std::string rename_to;
        std::string rename_from;
    };

    [[nodiscard]] const std::vector<RenamePair> & getRenameMap() const { return rename_map; }

    /// Column was renamed (lookup by value in rename_map)
    [[nodiscard]] bool columnHasNewName(const std::string & old_name) const;
    /// Get new name for column (lookup by value in rename_map)
    [[nodiscard]] std::string getColumnNewName(const std::string & old_name) const;
    /// Is this name is new name of column (lookup by key in rename_map)
    [[nodiscard]] bool isColumnRenamed(const std::string & new_name) const;
    /// Get column old name before rename (lookup by key in rename_map)
    [[nodiscard]] std::string getColumnOldName(const std::string & new_name) const;

    /// Column was dropped by a pending mutation (data in part is stale).
    /// `name` is the name the column has in the part, not in the current metadata.
    /// Never true for a system column of a patch part (`isPatchPartSystemColumn`).
    [[nodiscard]] bool isColumnDropped(const std::string & name, bool share_nested_offsets = true) const;
    [[nodiscard]] bool hasDroppedColumns() const { return !dropped_columns.empty(); }

    static bool isSupportedDataMutation(MutationCommand::Type type);
    static bool isSupportedAlterMutation(MutationCommand::Type type);
    static bool isSupportedMetadataMutation(MutationCommand::Type type);

    /// Adds the columns changed on the fly by the command.
    static void addUpdatedColumns(const MutationCommand & command, NameSet & updated_columns);

    [[nodiscard]] const NameSet & getAllUpdatedColumns() const { return all_updated_columns; }
    /// The `UPDATE` and `DELETE` commands applied on the fly, those of masking policies included.
    [[nodiscard]] const MutationCommands & getMutationCommands() const { return mutation_commands; }

    /// The columns a skip index must not depend on to be usable for this part: the columns updated on
    /// the fly (`getAllUpdatedColumns`) plus every name touched by a pending `DROP COLUMN` or
    /// `RENAME COLUMN`. A name dropped or renamed away can be reused by a new column right away (and
    /// an index with the old name can be added on it), while the part still holds the index file
    /// built over the old column; which column that file was built over is not recorded, so any
    /// pending drop or rename of an indexed name makes the index unusable until it is materialized.
    [[nodiscard]] NameSet getColumnsInvalidatingIndexes() const;
    [[nodiscard]] const NameSet & getColumnsUpdatedInPatches() const { return columns_updated_in_patches; }

    /// Whether a patch part has the column in a type other than `type_in_part`, which is null if the part does not store it.
    /// Then the value of a row comes from the part, from a patch or from the `DEFAULT` of the column, and only the whole
    /// column tells which one (a subcolumn does not show a NULL written before `ALTER MODIFY COLUMN` to a type without NULLs).
    [[nodiscard]] bool isPatchedInAnotherType(const String & column_name, const DataTypePtr & type_in_part) const;
    /// Whether a value of the column in a patch part may be NULL.
    [[nodiscard]] bool isNullableInPatches(const String & column_name) const;
    /// Columns an index over cannot read correctly regardless of how its granules were typed, as opposed
    /// to a value-preserving type change (ALTER MODIFY COLUMN): ALTER UPDATE, patches, a pending drop
    /// (the reader returns defaults) or a pending rename (the name now reads another column). The
    /// per-part type record certifies the type, never the values or the column identity, so these are
    /// not exempt from index invalidation even when the recorded type matches.
    [[nodiscard]] const NameSet & getValueUpdatedColumns() const { return value_updated_columns; }

    [[nodiscard]] bool hasPatches() const { return !patch_parts.empty(); }
    [[nodiscard]] bool hasMutations() const { return !mutation_commands.empty(); }
    /// Whether `getMutationSteps` may return steps.
    [[nodiscard]] bool mayHaveMutationSteps() const { return hasMutations() || (modified_column && hasPatches()); }
    [[nodiscard]] bool hasLightweightDelete() const;
    /// True if a pending ALTER DELETE filters out rows on read without touching any column.
    /// Such a delete is not reflected in all_updated_columns or _row_exists, so callers that
    /// reason about per-part data staleness (e.g. minmax-based top-k granule selection) must
    /// account for it separately.
    [[nodiscard]] bool hasDeleteMutation() const;

    /// Returns prewhere expression steps to apply
    /// mutations that affect columns from @read_columns.
    /// A pending ALTER MODIFY COLUMN is one of the steps if the values that it writes depend on its place among the updates.
    [[nodiscard]] PrewhereExprSteps getMutationSteps(
        const IMergeTreeDataPartInfoForReader & part_info,
        const NamesAndTypesList & read_columns,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context) const;

    [[nodiscard]] PatchPartsForReader getAllPatches() const { return patch_parts; }
    [[nodiscard]] PatchPartsForReader getPatchesForColumns(const NamesAndTypesList & read_columns, bool apply_deleted_mask) const;

private:
    void addMutationCommand(const MutationCommand & command, const ContextPtr & context);
    void addPatchPart(PatchPartInfoForReader patch_part);

    /// The commands of the on-fly chain a read task needs, and the storage columns that chain reads.
    struct MutationChainForRead
    {
        MutationCommands commands;
        Names read_columns;
    };

    [[nodiscard]] MutationChainForRead buildMutationChainForRead(
        const IMergeTreeDataPartInfoForReader & part_info,
        const NamesAndTypesList & read_columns,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context) const;

    /// ALTER MODIFY COLUMN replaces the NULLs that the new type cannot hold by the `DEFAULT` as of the version of the ALTER.
    /// Returns the columns that the `DEFAULT` reads if they may be updated on the fly before or after that, otherwise an empty set.
    [[nodiscard]] NameSet getUpdatedInputsOfModifiedColumn(
        const IMergeTreeDataPartInfoForReader & part_info,
        const MutationChainForRead & chain,
        const StorageSnapshotPtr & storage_snapshot) const;

    /// Returns a chain of actions that can be
    /// applied to block to execute mutation commands
    /// that affect columns from @read_columns.
    [[nodiscard]] std::vector<MutationActions> getMutationActions(
        const IMergeTreeDataPartInfoForReader & part_info,
        MutationChainForRead chain,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & context) const;

    /// Returns only mutations commands that affect columns from set, extending the set with the
    /// columns those commands read.
    MutationCommands filterMutationCommands(
        Names & read_columns,
        NameSet & read_columns_set,
        const StorageMetadataPtr & metadata_snapshot) const;

    /// Rename map new_name -> old_name.
    std::vector<RenamePair> rename_map;

    /// The conversions are for a patch part, whose system columns are not columns of the table.
    bool is_patch_part = false;

    /// Columns that were dropped by pending mutations.
    /// If a column with the same name is re-added, old data in parts should be ignored.
    NameSet dropped_columns;

    /// Every name used by a pending `RENAME COLUMN` (both sides) or `DROP COLUMN` command, as written
    /// in the command, before the normalization done for `rename_map` and `dropped_columns`.
    NameSet columns_touched_by_metadata_mutations;

    /// All mutations commands that should be applied.
    MutationCommands mutation_commands;

    /// The number of ALTER MODIFY COLUMN commands.
    /// Applying on-fly mutations is not supported
    /// in presence of more than one of such commands.
    size_t number_of_alter_mutations = 0;

    /// The column of the pending ALTER MODIFY COLUMN. It cannot be renamed or dropped until the mutation is finished.
    struct ModifiedColumn
    {
        String name;
        std::optional<UInt64> mutation_version;
    };
    std::optional<ModifiedColumn> modified_column;

    /// Names of columns which are updated by mutation commands.
    /// Used to check dependencies for ALTERs, lightweight deletes and MATERIALIZED columns
    NameSet all_updated_columns;

    /// Not a subset of all_updated_columns: also holds columns dropped or renamed by a pending mutation.
    NameSet value_updated_columns;

    /// Patches required to be applied for a part.
    PatchPartsForReader patch_parts;

    /// Non virtual columns stored in patches.
    NameSet columns_updated_in_patches;

    /// The different types of these columns in patches.
    UnorderedMapWithMemoryTracking<String, DataTypes> types_in_patches;
};

using AlterConversionsPtr = std::shared_ptr<const AlterConversions>;

struct MutationCounters
{
    Int64 num_data = 0;
    Int64 num_alter = 0;
    Int64 num_metadata = 0;

    void assertNotNegative() const;
};

}
