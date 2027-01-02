#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <Storages/MutationCommands.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>

namespace DB
{

struct StorageInMemoryMetadata;
class ColumnsDescription;
class IMergeTreeDataPartInfoForReader;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// Alter conversions which should be applied on-fly for part.
/// Built from of the most recent mutation commands for part.
/// Now ALTER RENAME COLUMN, ALTER DROP COLUMN, ALTER UPDATE and ALTER DELETE are applied,
/// as well as the freezing of the default of a column whose default expression was changed.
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

    /// Whether a drop of the column `dropped_name` drops the column `name`: the column itself, or with
    /// `share_nested_offsets` a column of the `Nested` data structure `dropped_name` (`n.a` for `n`).
    /// It is the rule of `isColumnDropped` for one drop.
    [[nodiscard]] static bool isColumnDroppedBy(const String & name, const String & dropped_name, bool share_nested_offsets);

    /// The default of a column frozen by a pending `FREEZE COLUMN DEFAULT` command (see
    /// `MutationCommand::FREEZE_COLUMN_DEFAULT`): the values of the column in the rows of a part that does not store it.
    struct FrozenDefault
    {
        DataTypePtr type;
        String default_expression; /// Empty for the default of `type`.
    };
    using FrozenDefaults = MapWithMemoryTracking<String, FrozenDefault>;

    /// The defaults frozen by pending commands, by the name the column has in the part. When several commands freeze
    /// the default of a column, the first one wins: its default is the one the rows of the part had before all of
    /// them. A `DROP COLUMN` or `CLEAR COLUMN` discards the defaults frozen before it, so every default here was
    /// frozen after the last pending drop of the column. What a drop of the column is depends on `share_nested_offsets`,
    /// the same way as in `isColumnDropped`: a drop of `n` drops `n.a` only when the setting is enabled.
    /// Use `tryGetFrozenColumnDefault` to find out what applies to a column of a part.
    [[nodiscard]] FrozenDefaults getFrozenDefaults(bool share_nested_offsets) const;
    [[nodiscard]] const FrozenDefault * tryGetFrozenDefault(const String & name_in_part, bool share_nested_offsets) const;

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

    /// Hash of the on-fly mutation commands and patch parts this object was built from; 0 if there are none.
    [[nodiscard]] UInt64 getReadOverlayHash() const { return read_overlay_hash; }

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

    /// The defaults frozen for a column by the pending commands (see `getFrozenDefaults`).
    struct PendingFrozenDefaults
    {
        /// The first default frozen after the last pending drop of the column itself.
        FrozenDefault frozen;

        /// A column with the name of the `Nested` data structure of this column (`n` for `n.a`) was dropped after
        /// `frozen`. Whether it drops this column as well depends on `share_nested_offsets`, which is known only
        /// when the default is looked up (see `isColumnDropped`).
        bool nested_dropped = false;

        /// The first default frozen after the last such drop.
        std::optional<FrozenDefault> frozen_after_nested_drop;
    };

    /// By the name the column has in the part.
    MapWithMemoryTracking<String, PendingFrozenDefaults> frozen_defaults;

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

    UInt64 read_overlay_hash = 0;
};

using AlterConversionsPtr = std::shared_ptr<const AlterConversions>;

/// The frozen default of a column that a part does not provide: the values of the column in the rows of the part do
/// not follow the current default expression of the column. The default is either recorded in the part
/// (`SerializationInfoByName::MissingColumnInfo`) or frozen by a pending mutation that has not recorded it in the part
/// yet (`AlterConversions::getFrozenDefaults`).
///
/// The caller has established that the column is not read from the files of the part: the part does not store it, or
/// a pending mutation drops what it stores. `name_in_part` is the name the part knows the column under (before the
/// pending renames). `alter_conversions` may be null.
///
/// A pending `DROP COLUMN` or `CLEAR COLUMN` discards the default recorded in the part when it drops `name_in_part`:
/// `AlterConversions` applies the commands in their order and records a drop under the name the part knows the
/// dropped column by. A drop of the current name of the column, when the part knows the column under another name,
/// is a drop of another column, which had the name before this one was renamed to it (`DROP COLUMN r, RENAME COLUMN
/// m TO r`), and does not discard the default.
///
/// With `with_pending_freezes` unset, only a default recorded in the part is returned.
std::optional<SerializationInfoByName::MissingColumnInfo> tryGetFrozenColumnDefault(
    const SerializationInfoByName & serialization_infos,
    const AlterConversions * alter_conversions,
    const String & name_in_part,
    bool share_nested_offsets,
    bool with_pending_freezes = true);

struct NestedSizesSource
{
    String name;
    String name_in_part;
};

/// The members of each `Nested` of `nested_names` that give its array sizes in a part: arrays in `columns`, stored as arrays
/// in `part_columns` (under the old name of a pending rename), not dropped by a pending mutation. In the order of `columns`.
std::vector<NestedSizesSource> getNestedSizesSourcesInPart(
    const NameSet & nested_names,
    const ColumnsDescription & columns,
    const ColumnsDescription & part_columns,
    const AlterConversions * alter_conversions,
    bool share_nested_offsets);

struct MutationCounters
{
    Int64 num_data = 0;
    Int64 num_alter = 0;
    Int64 num_metadata = 0;

    void assertNotNegative() const;
};

}
