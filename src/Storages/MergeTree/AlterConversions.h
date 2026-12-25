#pragma once

#include <Storages/MutationCommands.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <map>

namespace DB
{

struct StorageInMemoryMetadata;
class ColumnsDescription;
class IMergeTreeDataPartInfoForReader;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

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

    /// Splits `nested_names` by the version of the oldest pending mutation that is not applied on the fly and may read the
    /// `Nested`. The names that no such mutation reads have no version.
    [[nodiscard]] std::map<std::optional<UInt64>, NameSet> splitNestedByFirstRead(
        const NameSet & nested_names, const ColumnsDescription & columns) const;
    /// Whether the mutation `version` finds the column `name` of the part dropped or converted from an array. An ALTER after a
    /// mutation that rewrites all columns takes no sizes away: that mutation has stored the missing columns.
    [[nodiscard]] bool isArrayLostBefore(const String & name, UInt64 version) const;
    /// The arrays of `Nested` missing in the part whose sizes the part gives to the mutation `version`, but not to the mutation
    /// `next_version` (without it, to a read after all pending mutations): an ALTER in between takes the sizes away.
    [[nodiscard]] NameSet getColumnsLosingNestedSizes(
        const ColumnsDescription & columns,
        const ColumnsDescription & part_columns,
        UInt64 version,
        std::optional<UInt64> next_version) const;

    static bool isSupportedDataMutation(MutationCommand::Type type);
    static bool isSupportedAlterMutation(MutationCommand::Type type);
    static bool isSupportedMetadataMutation(MutationCommand::Type type);
    /// Whether the order of the command among the pending mutations matters even if it is not applied on the fly: it computes
    /// values from the columns of the part.
    static bool isNeededForOrder(const MutationCommand & command);

    /// Whether a mutation of `previous` reads the array sizes of a `Nested` that a later one takes away from the part, and `next`
    /// reads that `Nested` too. A task reads a missing column once for all its commands, so they need different tasks.
    static bool needsOtherNestedSizes(
        const MutationCommands & previous, const MutationCommands & next, const ColumnsDescription & part_columns);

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
    /// Columns an index over cannot read correctly regardless of how its granules were typed, as opposed
    /// to a value-preserving type change (ALTER MODIFY COLUMN): ALTER UPDATE, patches, a pending drop
    /// (the reader returns defaults) or a pending rename (the name now reads another column). The
    /// per-part type record certifies the type, never the values or the column identity, so these are
    /// not exempt from index invalidation even when the recorded type matches.
    [[nodiscard]] const NameSet & getValueUpdatedColumns() const { return value_updated_columns; }

    [[nodiscard]] bool hasPatches() const { return !patch_parts.empty(); }
    [[nodiscard]] bool hasMutations() const { return !mutation_commands.empty(); }
    [[nodiscard]] bool hasLightweightDelete() const;
    /// True if a pending ALTER DELETE filters out rows on read without touching any column.
    /// Such a delete is not reflected in all_updated_columns or _row_exists, so callers that
    /// reason about per-part data staleness (e.g. minmax-based top-k granule selection) must
    /// account for it separately.
    [[nodiscard]] bool hasDeleteMutation() const;

    /// Returns prewhere expression steps to apply
    /// mutations that affect columns from @read_columns.
    [[nodiscard]] PrewhereExprSteps getMutationSteps(
        const IMergeTreeDataPartInfoForReader & part_info,
        const NamesAndTypesList & read_columns,
        const StorageMetadataPtr & metadata_snapshot,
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
        const NamesAndTypesList & read_columns,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & context) const;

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

    /// The columns of the part that a pending mutation drops or converts to a type that is not an array, with its version.
    std::unordered_map<String, UInt64> versions_of_lost_arrays;

    /// The version of the oldest pending mutation that writes all columns of the table, the ones missing in the part too.
    std::optional<UInt64> version_of_full_rewrite;

    /// The pending mutations of data that are not applied on the fly, from the oldest one.
    MutationCommands not_applied_data_mutations;

    /// Every name used by a pending `RENAME COLUMN` (both sides) or `DROP COLUMN` command, as written
    /// in the command, before the normalization done for `rename_map` and `dropped_columns`.
    NameSet columns_touched_by_metadata_mutations;

    /// All mutations commands that should be applied.
    MutationCommands mutation_commands;

    /// The version of first ALTER MODIFY COLUMN command.
    std::optional<UInt64> version_of_alter_mutation;

    /// The number of ALTER MODIFY COLUMN commands.
    /// Applying on-fly mutations is not supported
    /// in presence of more than one of such commands.
    size_t number_of_alter_mutations = 0;

    /// Names of columns which are updated by mutation commands.
    /// Used to check dependencies for ALTERs, lightweight deletes and MATERIALIZED columns
    NameSet all_updated_columns;

    /// Not a subset of all_updated_columns: also holds columns dropped or renamed by a pending mutation.
    NameSet value_updated_columns;

    /// Patches required to be applied for a part.
    PatchPartsForReader patch_parts;

    /// Non virtual columns stored in patches.
    NameSet columns_updated_in_patches;
};

using AlterConversionsPtr = std::shared_ptr<const AlterConversions>;

struct NestedSizesSource
{
    String name;
    String name_in_part;
};

/// The members of each `Nested` of `nested_names` that give its array sizes in a part: arrays in `columns`, stored as arrays
/// in `part_columns` (under the old name of a pending rename), not dropped by a pending mutation. In the order of `columns`.
/// A read for the mutation `mutation_version` precedes the later ALTERs: all arrays of the part that no older ALTER takes away.
std::vector<NestedSizesSource> getNestedSizesSources(
    const NameSet & nested_names,
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns,
    const AlterConversions * alter_conversions,
    bool share_nested_offsets,
    std::optional<UInt64> mutation_version = {});

struct MutationCounters
{
    Int64 num_data = 0;
    Int64 num_alter = 0;
    Int64 num_metadata = 0;

    void assertNotNegative() const;
};

}
