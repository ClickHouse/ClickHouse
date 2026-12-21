#include <base/pathToString.h>
#include <set>
#include <Disks/IVolume.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartsMover.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/FailPoint.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int DIRECTORY_ALREADY_EXISTS;
}

namespace FailPoints
{
    extern const char stop_moving_part_before_swap_with_active[];
}

namespace
{

/// Contains minimal number of heaviest parts, which sum size on disk is greater than required.
/// If there are not enough summary size, than contains all parts.
class LargestPartsWithRequiredSize
{
    struct PartsSizeOnDiskComparator
    {
        bool operator()(const MergeTreeData::DataPartPtr & f, const MergeTreeData::DataPartPtr & s) const
        {
            /// If parts have equal sizes, than order them by names (names are unique)
            UInt64 first_part_size = f->getBytesOnDisk();
            UInt64 second_part_size = s->getBytesOnDisk();
            return std::tie(first_part_size, f->name) < std::tie(second_part_size, s->name);
        }
    };

    std::set<MergeTreeData::DataPartPtr, PartsSizeOnDiskComparator> elems;
    UInt64 required_size_sum;
    UInt64 current_size_sum = 0;

public:
    explicit LargestPartsWithRequiredSize(UInt64 required_sum_size_) : required_size_sum(required_sum_size_) {}

    void add(MergeTreeData::DataPartPtr part)
    {
        if (current_size_sum < required_size_sum)
        {
            elems.emplace(part);
            current_size_sum += part->getBytesOnDisk();
            return;
        }

        /// Adding smaller element
        if (!elems.empty() && (*elems.begin())->getBytesOnDisk() >= part->getBytesOnDisk())
            return;

        elems.emplace(part);
        current_size_sum += part->getBytesOnDisk();

        removeRedundantElements();
    }

    /// Weaken requirements on size
    void decreaseRequiredSizeAndRemoveRedundantParts(UInt64 size_decrease)
    {
        required_size_sum -= std::min(size_decrease, required_size_sum);
        removeRedundantElements();
    }

    /// Returns parts ordered by size
    MergeTreeData::DataPartsVector getAccumulatedParts()
    {
        MergeTreeData::DataPartsVector res;
        for (const auto & elem : elems)
            res.push_back(elem);
        return res;
    }

private:
    void removeRedundantElements()
    {
        while (!elems.empty() && (current_size_sum - (*elems.begin())->getBytesOnDisk() >= required_size_sum))
        {
            current_size_sum -= (*elems.begin())->getBytesOnDisk();
            elems.erase(elems.begin());
        }
    }
};

/// Bytes of the parts that any table is moving off each disk, by disk name.
struct PartsMovingOffDisks
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, UInt64> bytes TSA_GUARDED_BY(mutex);
};

PartsMovingOffDisks & partsMovingOffDisks()
{
    static PartsMovingOffDisks instance;
    return instance;
}

void countPartsMovingOffDisksUnlocked(MergeTreeMovingParts & parts_to_move, size_t from, PartsMovingOffDisks & moving_off)
    TSA_REQUIRES(moving_off.mutex)
{
    for (size_t i = from; i < parts_to_move.size(); ++i)
    {
        auto & entry = parts_to_move[i];
        String disk_name = entry.part->getDataPartStorage().getDiskName();
        UInt64 bytes = entry.part->getBytesOnDisk();

        UInt64 & counted = moving_off.bytes[disk_name];
        scope_guard release = [disk_name, bytes]
        {
            auto & moving_off_disks = partsMovingOffDisks();
            std::lock_guard lock(moving_off_disks.mutex);
            auto it = moving_off_disks.bytes.find(disk_name);
            chassert(it != moving_off_disks.bytes.end() && it->second >= bytes);
            if (it == moving_off_disks.bytes.end())
                return;
            it->second -= std::min(it->second, bytes);
            if (it->second == 0)
                moving_off_disks.bytes.erase(it);
        };
        counted += bytes;
        entry.moving_off_disk = std::move(release);
    }
}

}

void MergeTreePartsMover::countPartsMovingOffDisks(MergeTreeMovingParts & parts_to_move)
{
    auto & moving_off = partsMovingOffDisks();
    std::lock_guard lock(moving_off.mutex);
    countPartsMovingOffDisksUnlocked(parts_to_move, 0, moving_off);
}

bool MergeTreePartsMover::selectPartsForMove(
    MergeTreeMovingParts & parts_to_move,
    const AllowedMovingPredicate & can_move,
    const std::lock_guard<std::mutex> & /* moving_parts_lock */)
{
    unsigned parts_to_move_by_policy_rules = 0;
    unsigned parts_to_move_by_ttl_rules = 0;
    double parts_to_move_total_size_bytes = 0.0;
    size_t first_new_entry = parts_to_move.size();

    MergeTreeData::DataPartsVector data_parts = data->getDataPartsVectorForInternalUsage();

    if (data_parts.empty())
        return false;

    auto & moving_off = partsMovingOffDisks();
    std::lock_guard moving_off_lock(moving_off.mutex);

    std::unordered_map<DiskPtr, LargestPartsWithRequiredSize> need_to_move;
    const auto policy = data->getStoragePolicy();
    const auto & volumes = policy->getVolumes();

    if (!volumes.empty())
    {
        /// Do not check last volume
        for (size_t i = 0; i != volumes.size() - 1; ++i)
        {
            for (const auto & disk : volumes[i]->getDisks())
            {
                auto total_space = disk->getTotalSpace();
                auto unreserved_space = disk->getUnreservedSpace();
                if (total_space && unreserved_space)
                {
                    UInt64 required_maximum_available_space = static_cast<UInt64>(static_cast<double>(*total_space) * policy->getMoveFactor());

                    auto moving_off_it = moving_off.bytes.find(disk->getName());
                    UInt64 free_after_moves = *unreserved_space + (moving_off_it != moving_off.bytes.end() ? moving_off_it->second : 0);

                    if (free_after_moves < required_maximum_available_space && !disk->isBroken())
                        need_to_move.emplace(disk, required_maximum_available_space - free_after_moves);
                }
            }
        }
    }

    time_t time_of_move = time(nullptr);

    auto metadata_snapshot = data->getInMemoryMetadataPtr(data->getContext(), false);

    if (need_to_move.empty() && !metadata_snapshot->hasAnyMoveTTL())
        return false;

    for (const auto & part : data_parts)
    {
        String reason;
        /// Don't report message to log, because logging is excessive.
        if (!can_move(part, &reason))
            continue;

        auto ttl_entry = selectTTLDescriptionForTTLInfos(metadata_snapshot->getMoveTTLs(), part->ttl_infos.moves_ttl, time_of_move, true);

        auto to_insert = need_to_move.end();
        auto part_disk_name = part->getDataPartStorage().getDiskName();

        for (auto it = need_to_move.begin(); it != need_to_move.end(); ++it)
        {
            if (it->first->getName() == part_disk_name)
            {
                to_insert = it;
                break;
            }
        }

        ReservationPtr reservation;
        if (ttl_entry)
        {
            auto destination = data->getDestinationForMoveTTL(*ttl_entry);
            if (destination && !data->isPartInTTLDestination(*ttl_entry, *part))
                reservation = MergeTreeData::tryReserveSpace(part->getBytesOnDisk(), data->getDestinationForMoveTTL(*ttl_entry));
        }

        if (reservation) /// Found reservation by TTL rule.
        {
            parts_to_move.emplace_back(part, std::move(reservation));
            /// If table TTL rule satisfies on this part, won't apply policy rules on it.
            /// In order to not over-move, we need to "release" required space on this disk,
            /// possibly to zero.
            if (to_insert != need_to_move.end())
                to_insert->second.decreaseRequiredSizeAndRemoveRedundantParts(part->getBytesOnDisk());

            ++parts_to_move_by_ttl_rules;
            parts_to_move_total_size_bytes += static_cast<double>(part->getBytesOnDisk());
        }
        else
        {
            if (to_insert != need_to_move.end())
                to_insert->second.add(part);
        }
    }

    for (auto && move : need_to_move)
    {
        auto min_volume_index = policy->getVolumeIndexByDiskName(move.first->getName()) + 1;
        for (auto && part : move.second.getAccumulatedParts())
        {
            auto reservation = policy->reserve(part->getBytesOnDisk(), min_volume_index).value_or(nullptr);
            if (!reservation)
            {
                /// Next parts to move from this disk has greater size and same min volume index.
                /// There are no space for them.
                /// But it can be possible to move data from other disks.
                break;
            }
            parts_to_move.emplace_back(part, std::move(reservation));
            ++parts_to_move_by_policy_rules;
            parts_to_move_total_size_bytes += static_cast<double>(part->getBytesOnDisk());
        }
    }

    countPartsMovingOffDisksUnlocked(parts_to_move, first_new_entry, moving_off);

    if (!parts_to_move.empty())
    {
        LOG_DEBUG(log, "Selected {} parts to move according to storage policy rules and {} parts according to TTL rules, {} total", parts_to_move_by_policy_rules, parts_to_move_by_ttl_rules, ReadableSize(parts_to_move_total_size_bytes));
        return true;
    }
    return false;
}

void MergeTreePartsMover::assertLeaderMayContinueMove(std::optional<UInt64> admission_epoch, std::optional<UInt64> background_move_epoch) const
{
    /// Explicit `ALTER ... MOVE` commands carry their admission epoch through cloning, which can
    /// take arbitrary time. Background moves carry the epoch in which they were scheduled: the
    /// moves blocker that a lease loss cancels is cleared again by the next takeover without
    /// waiting for the moves still running, so the freshness of the lease alone would let a move
    /// of the previous epoch go on writing to shared storage in the new one.
    if (admission_epoch)
        data->assertWritableLeaderAtEpoch(*admission_epoch);
    else if (background_move_epoch ? !data->holdsLeaseOfEpoch(*background_move_epoch) : !data->mayMutateSharedStorage())
        throw Exception(ErrorCodes::ABORTED, "Cancelled moving parts: the leader lease is no longer fresh (leader_election).");
}

MergeTreePartsMover::TemporaryClonedPart MergeTreePartsMover::clonePart(
    const MergeTreeMoveEntry & moving_part,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<UInt64> admission_epoch,
    std::optional<UInt64> background_move_epoch) const
{
    /// Called for every copied chunk. Under `leader_election` the `moving/` directory is on shared
    /// storage, so besides the blocker, which is cancelled only once the heartbeat notices a lost lease,
    /// the copy must also stop as soon as the lease is stale or the leadership epoch has changed,
    /// rather than keep writing into a path the next leader may be using.
    auto cancellation_hook = [this, admission_epoch, background_move_epoch]()
    {
        if (moves_blocker.isCancelled())
            throw Exception(ErrorCodes::ABORTED, "Cancelled moving parts.");
        assertLeaderMayContinueMove(admission_epoch, background_move_epoch);
    };

    /// The leadership epoch this move belongs to. Sampled before the first fence below, so a
    /// lease lost and reacquired in between only makes the removals guarded by it more cautious.
    /// The partially copied directory of a failed copy, the temporary clone and, after the swap,
    /// the source copy are removed only by the lease holder in this epoch: after a lease loss the
    /// deterministic `moving/<part>` path may already be used by the next leader for its own move.
    const UInt64 move_epoch = admission_epoch.value_or(background_move_epoch.value_or(data->currentLeadershipEpoch()));
    std::function<bool()> may_remove_after_failure;
    if (data->hasLeaderElection())
    {
        may_remove_after_failure = [this, move_epoch]()
        {
            return data->mayMutateSharedStorage() && data->currentLeadershipEpoch() == move_epoch;
        };
    }
    cancellation_hook();

    auto settings = data->getSettings();
    auto part = moving_part.part;
    auto disk = moving_part.reserved_space->getDisk();
    LOG_DEBUG(log, "Cloning part {} from '{}' to '{}'", part->name, part->getDataPartStorage().getDiskName(), disk->getName());
    TemporaryClonedPart cloned_part;
    cloned_part.temporary_directory_lock = data->getTemporaryPartDirectoryHolder(part->name);

    MutableDataPartStoragePtr cloned_part_storage;
    bool preserve_blobs = false;
    if (disk->supportZeroCopyReplication() && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        /// Try zero-copy replication and fallback to default copy if it's not possible
        String path_to_clone = pathToGenericString(fs::path(data->getRelativeDataPath()) / MergeTreeData::MOVING_DIR_NAME / "");
        String relative_path = part->getDataPartStorage().getPartDirectory();
        if (disk->existsFile(path_to_clone + relative_path))
        {
            // If setting is on, we should've already cleaned moving/ dir on startup
            if (data->allowRemoveStaleMovingParts())
                throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS,
                    "Cannot clone part {} from '{}' to '{}': path '{}' already exists",
                    part->name, part->getDataPartStorage().getDiskName(), disk->getName(),
                    fullPath(disk, path_to_clone + relative_path));

            LOG_DEBUG(log, "Path {} already exists. Will remove it and clone again",
                fullPath(disk, path_to_clone + relative_path));
            /// The prelude mutates the shared `moving/` namespace before the per-chunk hook of the
            /// fallback copy is reached, so apply the same fence right before each mutation.
            cancellation_hook();
            disk->removeRecursive(pathToGenericString(fs::path(path_to_clone) / relative_path / ""));
        }

        cancellation_hook();
        disk->createDirectories(path_to_clone);

        /// TODO: Make it possible to fetch only zero-copy part without fallback to fetching a full-copy one
        auto zero_copy_part = data->tryToFetchIfShared(*part, disk, pathToGenericString(fs::path(path_to_clone) / part->name));

        if (zero_copy_part)
        {
            /// FIXME for some reason we cannot just use this part, we have to re-create it through MergeTreeDataPartBuilder
            preserve_blobs = true;
            zero_copy_part->is_temp = false;    /// Do not remove it in dtor
            cloned_part_storage = zero_copy_part->getDataPartStoragePtr();
        }
        else
        {
            LOG_INFO(log, "Part {} was not fetched, we are the first who move it to another disk, so we will copy it", part->name);
            cloned_part_storage = part->getDataPartStorage().clonePart(
                path_to_clone, part->getDataPartStorage().getPartDirectory(), disk, read_settings, write_settings, log, cancellation_hook, may_remove_after_failure);
        }
    }
    else
    {
        cloned_part_storage = part->makeCloneOnDisk(
            disk, MergeTreeData::MOVING_DIR_NAME, read_settings, write_settings, cancellation_hook, may_remove_after_failure);
    }

    MergeTreeDataPartBuilder builder(*data, part->name, cloned_part_storage, getReadSettings(), PartDirIntent::OpenExisting);
    cloned_part.part = std::move(builder).withPartFormatFromDisk().build();
    if (data->hasLeaderElection())
        cloned_part.part->move_leadership_epoch = move_epoch;
    LOG_TRACE(log, "Part {} was cloned to {}", part->name, cloned_part.part->getDataPartStorage().getFullPath());

    cloned_part.part->is_temp = false;
    if (data->allowRemoveStaleMovingParts())
    {
        cloned_part.part->is_temp = true;
        /// Setting it in case connection to zookeeper is lost while moving
        /// Otherwise part might be stuck in the moving directory due to the KEEPER_EXCEPTION in part's destructor
        if (preserve_blobs)
            cloned_part.part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::PRESERVE_BLOBS;
        else
            cloned_part.part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;
    }
    cloned_part.part->loadColumnsChecksumsIndexes(true, true);
    cloned_part.part->version->loadAndUpdateMetadata();
    cloned_part.part->modification_time = cloned_part.part->getDataPartStorage().getLastModified().epochTime();
    return cloned_part;
}

void MergeTreePartsMover::renameClonedPart(IMergeTreeDataPart & part) const
try
{
    part.is_temp = false;
    /// Mark it DeleteOnDestroy to ensure deleting in destructor
    /// if something goes wrong before swapping
    part.setState(MergeTreeDataPartState::DeleteOnDestroy);
    /// Don't remove new directory but throw an error because it may contain part which is currently in use.
    part.renameTo(part.name, /* remove_new_dir_if_exists */ false);

    /// `swapActivePart` installs the clone directly, without `preparePartForCommit`, so record the identity
    /// of its directory here, as `preparePartForCommit` does for the other parts that become active.
    if (data->hasLeaderElection())
        part.setSharedStorageIncarnation(data->getPartSharedStorageIncarnation(part));
}
catch (...)
{
    /// Check if part was renamed or not
    /// `renameTo()` does not provide strong exception guarantee in case of an exception
    if (part.isMovingPart())
    {
        /// Restore its temporary state
        part.is_temp = true;
        part.setState(MergeTreeDataPartState::Temporary);
    }
    throw;
}

void MergeTreePartsMover::swapClonedPart(
    TemporaryClonedPart & cloned_part, std::optional<UInt64> admission_epoch, std::optional<UInt64> background_move_epoch) const
{
    /// Used to get some stuck parts in the moving directory by stopping moves while pause is active
    FailPointInjection::pauseFailPoint(FailPoints::stop_moving_part_before_swap_with_active);
    if (moves_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled moving parts.");

    /// `getActiveContainingPart` and `swapActivePart` are called under the same lock
    /// to prevent part becoming inactive between calls
    auto part_lock = data->lockParts();
    auto active_part = data->getActiveContainingPart(cloned_part.part->name, part_lock);

    /// It's ok, because we don't block moving parts for merges or mutations
    if (!active_part || active_part->name != cloned_part.part->name)
    {
        LOG_INFO(log,
            "Failed to swap {}. Active part doesn't exist (containing part {}). "
            "Possible it was merged or mutated. Part on path '{}' {}",
            cloned_part.part->name,
            active_part ? active_part->name : "doesn't exist",
            cloned_part.part->getDataPartStorage().getFullPath(),
            data->allowRemoveStaleMovingParts() ? "will be removed" : "will remain intact (set <allow_remove_stale_moving_parts> in config.xml, exercise caution when using)");
        return;
    }

    /// A copy made while a transaction was removing the part has that transaction's `removal_tid`, but not its lock
    if (const auto removal_tid = cloned_part.part->version->getInfo().removal_tid; !removal_tid.isEmpty())
    {
        LOG_INFO(log,
            "Failed to swap {}. It was copied while transaction {} was removing it. Part on path '{}' {}",
            cloned_part.part->name, removal_tid, cloned_part.part->getDataPartStorage().getFullPath(),
            data->allowRemoveStaleMovingParts() ? "will be removed" : "will remain intact (set <allow_remove_stale_moving_parts> in config.xml, exercise caution when using)");
        return;
    }

    /// It is safe to acquire zero-copy lock for the temporary part here
    /// because no one can fetch it until it is *swapped*.
    ///
    /// Set ASK_KEEPER to try to unlock it in destructor if something goes wrong before *renaming*
    /// If unlocking is failed we will not get a stuck part in moving directory
    /// because it will be renamed to delete_tmp_<name> beforehand and cleaned up later.
    /// Worst outcomes: trash in object storage and/or orphaned shared zero-copy lock. It is acceptable.
    /// See DataPartStorageOnDiskBase::remove().
    cloned_part.part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::ASK_KEEPER;
    data->lockSharedData(*cloned_part.part, /* replace_existing_lock = */ true);

    assertLeaderMayContinueMove(admission_epoch, background_move_epoch);

    renameClonedPart(*cloned_part.part);

    /// If server goes down here we will get two copy of the part with the same name on different disks.
    /// And on the next ClickHouse startup during loading parts the first copy (in the order of defining disks
    /// in the storage policy) will be loaded as Active, the second one will be loaded as Outdated and removed as duplicate.
    /// See MergeTreeData::loadDataParts().
    data->swapActivePart(cloned_part.part, part_lock);

    LOG_TRACE(log, "Part {} was moved to {}", cloned_part.part->name, cloned_part.part->getDataPartStorage().getFullPath());

    cloned_part.temporary_directory_lock = {};
}

}
