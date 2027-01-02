#pragma once

#include <functional>
#include <optional>
#include <vector>
#include <base/scope_guard.h>
#include <Disks/StoragePolicy.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MovesList.h>
#include <Common/ActionBlocker.h>

namespace DB
{

enum class MovePartsOutcome : uint8_t
{
    PartsMoved,
    NothingToMove,
    MovesAreCancelled,
    MoveWasPostponedBecauseOfZeroCopy,
    CannotScheduleMove,
};

/// Active part from storage and destination reservation where it has to be moved
struct MergeTreeMoveEntry
{
    /// Counts the part as being moved off its disk while the entry lives. Declared first,
    /// so it is released after `part`, whose release frees the space.
    scope_guard moving_off_disk;
    std::shared_ptr<const IMergeTreeDataPart> part;
    ReservationPtr reserved_space;

    MergeTreeMoveEntry(const std::shared_ptr<const IMergeTreeDataPart> & part_, ReservationPtr reservation_)
        : part(part_), reserved_space(std::move(reservation_))
    {
    }
};

using MergeTreeMovingParts = std::vector<MergeTreeMoveEntry>;

/** Can select parts for background moves, clone them to appropriate disks into
 * /detached directory and replace them into active parts set
 */
class MergeTreePartsMover
{
private:
    /// Callback tells that part is not participating in background process
    using AllowedMovingPredicate = std::function<bool(const std::shared_ptr<const IMergeTreeDataPart> &, String * reason)>;

public:

    explicit MergeTreePartsMover(MergeTreeData * data_)
        : data(data_)
        , log(getLogger("MergeTreePartsMover"))
    {
    }

    struct TemporaryClonedPart
    {
        MergeTreeMutableDataPartPtr part;
        scope_guard temporary_directory_lock;
    };

    /// Select parts for background moves according to storage_policy configuration.
    /// The parts that any table is moving off a disk count as free space of that disk.
    /// Returns true if at least one part was selected for move.
    bool selectPartsForMove(
        MergeTreeMovingParts & parts_to_move,
        const AllowedMovingPredicate & can_move,
        const std::lock_guard<std::mutex> & moving_parts_lock);

    /// Counts the parts as moving off their disks while their entries live (for `ALTER TABLE ... MOVE`).
    static void countPartsMovingOffDisks(MergeTreeMovingParts & parts_to_move);

    /// Copies part to selected reservation in detached folder. Throws exception if part already exists.
    [[nodiscard]] TemporaryClonedPart clonePart(
        const MergeTreeMoveEntry & moving_part,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<UInt64> admission_epoch = {},
        std::optional<UInt64> background_move_epoch = {}) const;

    /// Replaces cloned part from detached directory into active data parts set.
    /// Replacing part changes state to DeleteOnDestroy and will be removed from disk after destructor of
    /// IMergeTreeDataPart called. If replacing part doesn't exists or not active (committed) than
    /// cloned part will be removed and log message will be reported. It may happen in case of concurrent
    /// merge or mutation.
    void swapClonedPart(
        TemporaryClonedPart & cloned_part, std::optional<UInt64> admission_epoch = {}, std::optional<UInt64> background_move_epoch = {}) const;

    /// Under `leader_election`, throw if this node may no longer write to shared storage for this move:
    /// the lease is stale, or the leadership epoch differs from the one the move was admitted in:
    /// `admission_epoch` for an explicit command, `background_move_epoch` for a background move.
    void assertLeaderMayContinueMove(std::optional<UInt64> admission_epoch, std::optional<UInt64> background_move_epoch) const;

    /// Rename cloned part from `moving/` directory to the actual part storage
    void renameClonedPart(IMergeTreeDataPart & part) const;

    /// Can stop background moves and moves from queries
    ActionBlocker moves_blocker;

private:

    MergeTreeData * data;
    LoggerPtr log;
};


}
