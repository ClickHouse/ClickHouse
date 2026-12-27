#pragma once

#include <limits>
#include <optional>
#include <tuple>
#include <vector>
#include <array>
#include <base/types.h>
#include <base/DayNum.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>


namespace DB
{

/// Information about partition and the range of blocks contained in the part.
/// Allows determining if parts are disjoint or one part fully contains the other.
struct MergeTreePartInfo
{
public:
    enum class Kind
    {
        /// Regular data part. Created on inserts, merges and mutations.
        Regular,
        /// Patch data part. Created on lightweight updates. Contains only subset of
        /// columns updated in query and extra system columns (see PatchPartsInfo.h).
        /// Can be applied to regular data parts on reading to get the latest state of data.
        Patch,
    };

    static Kind getKind(const String & partition_id)
    {
        return partition_id.starts_with(PATCH_PART_PREFIX) ? Kind::Patch : Kind::Regular;
    }

private:
    Kind kind = Kind::Regular;
    String partition_id;

public:
    Int64 min_block = 0;
    Int64 max_block = 0;
    UInt32 level = 0;
    Int64 mutation = 0;   /// If the part has been mutated or contains mutated parts, is equal to mutation version number.

    bool use_legacy_max_level = false;  /// For compatibility. TODO remove it

    MergeTreePartInfo() = default;

    MergeTreePartInfo(String partition_id_, Int64 min_block_, Int64 max_block_, UInt32 level_)
        : kind(getKind(partition_id_)), partition_id(std::move(partition_id_)), min_block(min_block_), max_block(max_block_), level(level_)
    {
    }

    MergeTreePartInfo(String partition_id_, Int64 min_block_, Int64 max_block_, UInt32 level_, Int64 mutation_)
        : kind(getKind(partition_id_)), partition_id(std::move(partition_id_)), min_block(min_block_), max_block(max_block_), level(level_), mutation(mutation_)
    {
    }

    [[nodiscard]] Kind getKind() const { return kind;}
    [[nodiscard]] bool isPatch() const { return kind == Kind::Patch; }

    void setPartitionId(const String & new_partition_id)
    {
        kind = getKind(new_partition_id);
        partition_id = new_partition_id;
    }

    [[nodiscard]] const String & getPartitionId() const { return partition_id; }
    [[nodiscard]] String getOriginalPartitionId() const;

    [[nodiscard]] auto toTuple() const { return std::tie(kind, partition_id, min_block, max_block, level, mutation); }
    auto operator<=>(const MergeTreePartInfo & rhs) const { return toTuple() <=> rhs.toTuple();}
    bool operator==(const MergeTreePartInfo & rhs) const { return toTuple() == rhs.toTuple(); }

    /// Agrees with `operator==`, for use as a hash-table key.
    [[nodiscard]] UInt64 hash() const;

    /// Get block number that can be used to determine which mutations we still need to apply to this part
    /// (all mutations with version greater than this block number).
    [[nodiscard]] Int64 getDataVersion() const { return mutation ? mutation : min_block; }

    /// True if contains rhs (this part is obtained by merging rhs with some other parts or mutating rhs)
    [[nodiscard]] bool contains(const MergeTreePartInfo & rhs) const
    {
        /// Containing part may have equal level iff block numbers are equal (unless level is MAX_LEVEL)
        /// (e.g. all_0_5_2 does not contain all_0_4_2, but all_0_5_3 or all_0_4_2_9 do)
        bool strictly_contains_block_range = (min_block == rhs.min_block && max_block == rhs.max_block)
            || level > rhs.level
            || level == MAX_LEVEL
            || level == LEGACY_MAX_LEVEL;

        return partition_id == rhs.getPartitionId()        /// Parts for different partitions are not merged
            && min_block <= rhs.min_block
            && max_block >= rhs.max_block
            && level >= rhs.level
            && mutation >= rhs.mutation
            && strictly_contains_block_range;
    }

    /// Part was created with mutation of parent_candidate part
    [[nodiscard]] bool isMutationChildOf(const MergeTreePartInfo & parent_candidate) const
    {
        return partition_id == parent_candidate.getPartitionId()
            && min_block == parent_candidate.min_block
            && max_block == parent_candidate.max_block
            && level == parent_candidate.level
            && mutation >= parent_candidate.mutation;
    }

    /// Return part mutation version, if part wasn't mutated return zero
    [[nodiscard]] Int64 getMutationVersion() const
    {
        return mutation;
    }

    /// True if parts do not intersect in any way.
    [[nodiscard]] bool isDisjoint(const MergeTreePartInfo & rhs) const
    {
        return partition_id != rhs.getPartitionId()
            || min_block > rhs.max_block
            || max_block < rhs.min_block;
    }

    [[nodiscard]] bool isFakeDropRangePart() const
    {
        /// LEGACY_MAX_LEVEL was previously used for REPLACE/MOVE PARTITION
        return level == MergeTreePartInfo::MAX_LEVEL || level == MergeTreePartInfo::LEGACY_MAX_LEVEL;
    }

    [[nodiscard]] String getPartNameAndCheckFormat(MergeTreeDataFormatVersion format_version) const;
    [[nodiscard]] String getPartNameForLogs() const;
    [[nodiscard]] String getPartNameV1() const;
    [[nodiscard]] String getPartNameV0(DayNum left_date, DayNum right_date) const;
    [[nodiscard]] UInt64 getBlocksCount() const
    {
        return static_cast<UInt64>(max_block - min_block + 1);
    }

    /// Writes at `DBMS_MERGE_TREE_PART_INFO_VERSION`.
    void serialize(WriteBuffer & out) const;
    /// Throws `LOGICAL_ERROR` for a version it has no layout for.
    void serialize(WriteBuffer & out, UInt64 version) const;
    [[nodiscard]] String describe() const;
    /// Reads every version up to `DBMS_MERGE_TREE_PART_INFO_VERSION`.
    void deserialize(ReadBuffer & in);

    /// Simple sanity check for partition ID. Checking that it's not too long or too short, doesn't contain a lot of '_'.
    static void validatePartitionID(const ASTPtr & partition_id_ast, MergeTreeDataFormatVersion format_version);

    static MergeTreePartInfo fromPartName(const String & part_name, MergeTreeDataFormatVersion format_version);

    static std::optional<MergeTreePartInfo> tryParsePartName(
        std::string_view part_name, MergeTreeDataFormatVersion format_version);

    static void parseMinMaxDatesFromPartName(const String & part_name, DayNum & min_date, DayNum & max_date);

    static bool contains(const String & outer_part_name, const String & inner_part_name, MergeTreeDataFormatVersion format_version);

    static bool areAllBlockNumbersCovered(const MergeTreePartInfo & blocks_range, std::vector<MergeTreePartInfo> candidates);

    static constexpr UInt32 MAX_LEVEL = 999999999;
    /// The maximum block number cannot be higher than the maximum sequence number that Keeper can handle.
    /// The sequence number was Int32 originally, it was recently changed to Int64 (https://github.com/ClickHouse/ClickHouse/pull/99120).
    /// To be safe, we keep it as Int32, but more than doubled than the old maximum block number (999999999).
    /// Once we are sure bigger block numbers don't cause any issues, we can increase it even higher.
    static constexpr UInt32 MAX_BLOCK_NUMBER = static_cast<UInt32>(std::numeric_limits<Int32>::max());
    static constexpr std::string_view PATCH_PART_PREFIX = "patch-";
    /// The full prefix of patch part is "patch-<hash>-".
    /// The size of hash is 32 chars plus 1 char for extra dash.
    static constexpr UInt64 PATCH_PART_PREFIX_SIZE = PATCH_PART_PREFIX.size() + 32 + 1;
    static constexpr UInt32 LEGACY_MAX_LEVEL = std::numeric_limits<decltype(level)>::max();
};

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

/// Information about detached part, which includes its prefix in
/// addition to the above fields.
struct DetachedPartInfo : public MergeTreePartInfo
{
    String dir_name;
    String prefix;

    DiskPtr disk;

    /// If false, MergeTreePartInfo is in invalid state (directory name was not successfully parsed).
    bool valid_name{};

    /// True if the directory name carried a "_tryN" suffix that was stripped before parsing.
    /// Such directories are leftover copies created by failed detach renames: they are valid
    /// enough to be listed and dropped, but must not be considered as candidates for ATTACH,
    /// because their on-disk name is not a parsable part name.
    bool has_try_suffix{};

    static constexpr auto DETACH_REASONS = std::to_array<std::string_view>({
        "broken",
        "unexpected",
        "noquorum",
        "ignored",
        "broken-on-start",
        "clone",
        "attaching",
        "inactive",
        "deleting",
        "tmp-fetch",
        "covered-by-broken",
        "merge-not-byte-identical",
        "mutate-not-byte-identical",
        "broken-from-backup",
        "fsync-failed",
    });

    static constexpr auto DETACHED_REASONS_REMOVABLE_BY_TIMEOUT = std::to_array<std::string_view>({
        "broken",
        "unexpected",
        "noquorum",
        "ignored",
        "broken-on-start",
        "deleting",
        "clone",
        "merge-not-byte-identical",
        "mutate-not-byte-identical",
        "broken-from-backup",
    });

    inline static const std::string TRY_N_SUFFIX = "_try";

    /// NOTE: It may parse part info incorrectly.
    /// For example, if prefix contains '_' or if DETACH_REASONS doesn't contain prefix.
    // This method has different semantics with MergeTreePartInfo::tryParsePartName.
    // Detached parts are always parsed regardless of their validity.
    // DetachedPartInfo::valid_name field specifies whether parsing was successful or not.
    static DetachedPartInfo parseDetachedPartName(const DiskPtr & disk, std::string_view dir_name, MergeTreeDataFormatVersion format_version);

private:
    void addParsedPartInfo(const MergeTreePartInfo & part);
};

using DetachedPartsInfo = std::vector<DetachedPartInfo>;

}

namespace std
{

template <> struct hash<DB::MergeTreePartInfo>
{
    size_t operator()(const DB::MergeTreePartInfo & part) const { return part.hash(); }
};

}
