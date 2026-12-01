#include <Storages/StorageSimpleReplicatedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/PartitionCommands.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <filesystem>


namespace fs = std::filesystem;

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsMilliseconds insert_quorum_timeout;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int TOO_FEW_LIVE_REPLICAS;
    extern const int UNFINISHED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{

/// How many requests to send to Keeper at once.
constexpr size_t KEEPER_BATCH_SIZE = 100;

}


/// ---------------------------------------------------------------------------------------------------------------------
/// Adding new parts
/// ---------------------------------------------------------------------------------------------------------------------

std::vector<Strings> StorageSimpleReplicatedMergeTree::commitNewParts(std::vector<NewPart> & parts, Int64 metadata_version_to_check, ContextPtr query_context)
{
    if (parts.empty())
        return {};

    assertNotReadonly();
    auto zookeeper = getZooKeeper();

    const auto & query_settings = query_context->getSettingsRef();

    /// The number of replicas that have to confirm that they have the parts.
    size_t quorum = 0;
    {
        const auto & insert_quorum = query_settings[Setting::insert_quorum];
        if (insert_quorum.is_auto || insert_quorum.valueOr(0) > 1)
        {
            Strings replicas = zookeeper->getChildren(fs::path(zookeeper_path) / "replicas");
            quorum = insert_quorum.is_auto ? replicas.size() / 2 + 1 : insert_quorum.valueOr(0);

            if (quorum > 1)
            {
                size_t active_replicas = getActiveReplicas(zookeeper).size();
                if (active_replicas < quorum)
                    throw Exception(ErrorCodes::TOO_FEW_LIVE_REPLICAS,
                        "Number of alive replicas ({}) is less than requested quorum ({}/{})", active_replicas, quorum, replicas.size());
            }
        }
    }

    /// The nodes of the partitions are created in advance, they are never removed.
    {
        NameSet partitions_to_create;
        {
            std::lock_guard lock(state_mutex);
            for (const auto & new_part : parts)
            {
                const auto & partition_id = new_part.part->info.getPartitionId();
                if (!common_parts.contains(partition_id))
                    partitions_to_create.insert(partition_id);
            }
        }

        for (const auto & partition_id : partitions_to_create)
            zookeeper->createIfNotExists(getPartitionPath(partition_id), "");
    }

    const time_t create_time = time(nullptr);

    std::vector<MergeTreePartInfo> new_infos(parts.size());
    std::vector<String> new_names(parts.size());
    std::vector<String> headers(parts.size());
    for (size_t i = 0; i < parts.size(); ++i)
        headers[i] = getPartHeader(parts[i].part);

    /// The parts are being added: the replica is registered as having them before they are in its working set.
    {
        std::lock_guard lock(state_mutex);
        ++commits_in_progress;
    }
    SCOPE_EXIT({
        std::lock_guard lock(state_mutex);
        --commits_in_progress;
    });

    /// For every request: the index of the part and the index of the block identifier, or -1 if the request is not about a block identifier.
    std::vector<std::pair<ssize_t, ssize_t>> request_origins;

    auto set_new_names = [&](Int64 first_block_number)
    {
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto info = parts[i].part->info;
            info.min_block = first_block_number + static_cast<Int64>(i);
            info.max_block = info.min_block;
            if (parts[i].reset_level)
            {
                info.mutation = 0;
                bool keep_non_zero_level = merging_params.mode != MergingParams::Ordinary;
                info.level = (keep_non_zero_level && info.level > 0) ? 1 : 0;
            }
            new_infos[i] = info;
            new_names[i] = parts[i].part->getNewName(info);
        }
    };

    Int64 first_block_number = 0;
    size_t failed_request_index = 0;

    auto code = commitWithBlockNumbers(
        parts.size(),
        [&](Int64 block_number, Coordination::Requests & ops)
        {
            set_new_names(block_number);
            request_origins.clear();

            for (size_t i = 0; i < parts.size(); ++i)
            {
                PartEntry entry;
                entry.type = PartEntry::Type::Insert;
                entry.create_time = create_time;
                entry.creator = replica_name;
                entry.block_ids = parts[i].block_ids;
                entry.part_header = headers[i];
                entry.replicas.push_back(replica_name);

                ops.emplace_back(zkutil::makeCreateRequest(getPartPath(new_infos[i], new_names[i]), entry.toString(), zkutil::CreateMode::Persistent));
                request_origins.emplace_back(i, -1);

                for (size_t j = 0; j < parts[i].block_ids.size(); ++j)
                {
                    ops.emplace_back(zkutil::makeCreateRequest(
                        fs::path(zookeeper_path) / "blocks" / parts[i].block_ids[j], new_names[i], zkutil::CreateMode::Persistent));
                    request_origins.emplace_back(i, j);
                }
            }

            /// The parts are written with the metadata that must be the current metadata of the table:
            /// otherwise the mutations of the ALTER queries that are already assigned would not be applied to the parts.
            if (metadata_version_to_check >= 0)
            {
                ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "metadata", static_cast<Int32>(metadata_version_to_check)));
                request_origins.emplace_back(-1, -1);
            }
        },
        [&](const zkutil::ZooKeeperPtr & keeper, Int64 block_number)
        {
            set_new_names(block_number);
            String data;
            return keeper->tryGet(getPartPath(new_infos[0], new_names[0]), data) && PartEntry::parse(data).creator == replica_name;
        },
        first_block_number,
        failed_request_index);

    if (code != Coordination::Error::ZOK)
    {
        chassert(failed_request_index < request_origins.size());
        auto [part_index, block_index] = request_origins[failed_request_index];

        if (code == Coordination::Error::ZNODEEXISTS && part_index >= 0 && block_index >= 0)
        {
            /// Some blocks are already inserted. Find all of them.
            std::vector<Strings> conflicts(parts.size());
            for (size_t i = 0; i < parts.size(); ++i)
            {
                if (parts[i].block_ids.empty())
                    continue;

                std::vector<String> paths;
                for (const auto & block_id : parts[i].block_ids)
                    paths.push_back(fs::path(zookeeper_path) / "blocks" / block_id);

                auto responses = zookeeper->exists(paths);
                for (size_t j = 0; j < paths.size(); ++j)
                    if (responses[j].error == Coordination::Error::ZOK)
                        conflicts[i].push_back(parts[i].block_ids[j]);
            }

            /// The block could be removed in the meantime (by the cleanup or with the removal of its partition), then try again.
            if (std::ranges::all_of(conflicts, [](const Strings & ids) { return ids.empty(); }))
                return commitNewParts(parts, metadata_version_to_check, query_context);

            return conflicts;
        }

        if (code == Coordination::Error::ZBADVERSION && part_index < 0)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The metadata of the table was changed while the data was being written. The INSERT has to be repeated");

        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::ABORTED, "Cannot add parts to the table: its structure in Keeper was removed");

        throw Coordination::Exception::fromMessage(code, "Cannot add parts to the common set of parts");
    }

    /// The parts are in the common set of parts. Add them to the working set of the replica.
    Strings added_parts;
    {
        Transaction transaction(*this, NO_TRANSACTION_RAW);
        {
            /// The mutex is locked while the parts are being added, so a part cannot be added
            /// after the removal of its range was processed, see `processDropMarkers`.
            std::lock_guard state_lock(state_mutex);
            auto parts_lock = lockParts();

            for (size_t i = 0; i < parts.size(); ++i)
            {
                auto & part = parts[i].part;
                part->info = new_infos[i];
                part->setName(new_names[i]);

                if (isInRemovedRange(new_infos[i]))
                {
                    /// The partition was removed right after the part was inserted.
                    LOG_INFO(log, "Part {} was removed by a concurrent query right after it was inserted", new_names[i]);
                    continue;
                }

                addCommonPart(new_names[i]);
                renameTempPartAndAdd(part, transaction, parts_lock, /*rename_in_transaction=*/ false);
                added_parts.push_back(new_names[i]);
            }

            transaction.commit(parts_lock);
        }
    }

    background_operations_assignee.trigger();

    if (quorum > 1 && !added_parts.empty())
        waitForQuorum(zookeeper, added_parts, quorum, query_settings[Setting::insert_quorum_timeout].totalMilliseconds(), query_context);

    return {};
}

void StorageSimpleReplicatedMergeTree::waitForQuorum(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, size_t quorum, UInt64 timeout_ms, ContextPtr query_context)
{
    LOG_DEBUG(log, "Waiting for {} replicas to have the parts {}", quorum, fmt::join(part_names, ", "));

    std::vector<MergeTreePartInfo> infos;
    for (const auto & part_name : part_names)
        infos.push_back(MergeTreePartInfo::fromPartName(part_name, format_version));

    Stopwatch watch;
    while (true)
    {
        checkCanContinueWaiting(query_context);

        bool satisfied = true;

        for (const auto & info : infos)
        {
            /// The part can be merged while we are waiting, then check the part that contains it.
            const String partition_path = getPartitionPath(info.getPartitionId());

            Strings names_in_partition;
            if (zookeeper->tryGetChildren(partition_path, names_in_partition) != Coordination::Error::ZOK)
                continue;

            String containing_part;
            for (const auto & name : names_in_partition)
            {
                auto common_info = MergeTreePartInfo::tryParsePartName(name, format_version);
                if (common_info && common_info->contains(info))
                {
                    containing_part = name;
                    break;
                }
            }

            /// The part was removed.
            if (containing_part.empty())
                continue;

            String data;
            if (!zookeeper->tryGet(fs::path(partition_path) / containing_part, data))
            {
                satisfied = false;
                continue;
            }

            auto entry = PartEntry::parse(data);
            if (entry.type == PartEntry::Type::Drop)
                continue;

            if (!entry.isProduced() || entry.replicas.size() < quorum)
                satisfied = false;
        }

        if (satisfied)
            return;

        if (watch.elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "The data is inserted, but the quorum of {} replicas was not reached in {} ms. The other replicas will get the data later",
                quorum, timeout_ms);

        sleepForMilliseconds(50);
    }
}

void StorageSimpleReplicatedMergeTree::attachRestoredParts(
    MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> &)
{
    std::vector<NewPart> new_parts;
    for (auto & part : parts)
        new_parts.push_back(NewPart{.part = part, .block_ids = {}, .reset_level = false});

    commitNewParts(new_parts, -1, query_context);
}

PartitionCommandsResultInfo StorageSimpleReplicatedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr query_context)
{
    assertNotReadonly();

    PartitionCommandsResultInfo results;
    PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
    MutableDataPartsVector loaded_parts = tryLoadPartsToAttach(command, query_context, renamed_parts);

    /// The parts that are attached to several replicas are attached to the table only once:
    /// the hash of the part is used as the identifier of the block for deduplication.
    std::vector<NewPart> new_parts;
    std::vector<size_t> indexes;
    for (size_t i = 0; i < loaded_parts.size(); ++i)
    {
        /// The version metadata is written on part creation to distinguish the part from the parts that were created by a transaction.
        loaded_parts[i]->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);

        NewPart new_part;
        new_part.part = loaded_parts[i];
        new_part.block_ids.push_back(loaded_parts[i]->info.getPartitionId() + "_" + loaded_parts[i]->checksums.getTotalChecksumHex());
        new_part.reset_level = true;
        new_parts.push_back(std::move(new_part));
        indexes.push_back(i);
    }

    Strings old_names;
    for (const auto & part : loaded_parts)
        old_names.push_back(part->name);

    while (!new_parts.empty())
    {
        auto conflicts = commitNewParts(new_parts, -1, query_context);
        if (conflicts.empty())
            break;

        /// Skip the parts that are already attached by another replica.
        std::vector<NewPart> remaining_parts;
        std::vector<size_t> remaining_indexes;
        for (size_t i = 0; i < new_parts.size(); ++i)
        {
            if (conflicts[i].empty())
            {
                remaining_parts.push_back(std::move(new_parts[i]));
                remaining_indexes.push_back(indexes[i]);
            }
            else
            {
                LOG_INFO(log, "Part {} is not attached, because the same part is already attached to the table", old_names[indexes[i]]);
            }
        }

        new_parts = std::move(remaining_parts);
        indexes = std::move(remaining_indexes);
    }

    for (size_t i = 0; i < new_parts.size(); ++i)
    {
        size_t index = indexes[i];

        results.push_back(PartitionCommandResultInfo{
            .command_type = "ATTACH_PART",
            .partition_id = new_parts[i].part->info.getPartitionId(),
            .part_name = new_parts[i].part->name,
            .old_part_name = renamed_parts.old_and_new_names[index].old_dir,
        });

        /// The directory in `detached` does not exist anymore.
        renamed_parts.old_and_new_names[index].old_dir.clear();
        LOG_INFO(log, "Attached part {} as {}", old_names[index], new_parts[i].part->name);
    }

    return results;
}

void StorageSimpleReplicatedMergeTree::replacePartitionFrom(const StoragePtr &, const ASTPtr &, bool, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "REPLACE PARTITION and ATTACH PARTITION FROM are not supported by {} yet", getName());
}

void StorageSimpleReplicatedMergeTree::movePartitionToTable(const StoragePtr &, const ASTPtr &, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MOVE PARTITION TO TABLE is not supported by {} yet", getName());
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Removal of data
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::removeBlocksOfRemovedParts(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & removed_ranges_infos)
{
    /// The identifiers of the blocks are removed, so the same data can be inserted again after it was removed.
    /// An identifier starts with the identifier of the partition, and the value of the node is the name of the part.
    const String blocks_path = fs::path(zookeeper_path) / "blocks";

    Strings blocks = zookeeper->getChildren(blocks_path);
    Strings candidates;
    for (const auto & block : blocks)
    {
        for (const auto & range : removed_ranges_infos)
        {
            if (block.starts_with(range.getPartitionId() + "_"))
            {
                candidates.push_back(block);
                break;
            }
        }
    }

    for (size_t batch_begin = 0; batch_begin < candidates.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(candidates.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<String> paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(fs::path(blocks_path) / candidates[i]);

        auto responses = zookeeper->tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error != Coordination::Error::ZOK)
                continue;

            auto part_info = MergeTreePartInfo::tryParsePartName(responses[i].data, format_version);
            if (!part_info)
                continue;

            bool is_removed = std::ranges::any_of(removed_ranges_infos, [&](const MergeTreePartInfo & range) { return range.contains(*part_info); });
            if (is_removed)
                zookeeper->tryRemove(paths[i]);
        }
    }
}

void StorageSimpleReplicatedMergeTree::dropPartsInPartitions(const std::vector<String> & partition_ids, bool detach, ContextPtr query_context)
{
    assertNotReadonly();
    auto zookeeper = getZooKeeper();

    Strings markers;
    std::vector<MergeTreePartInfo> marker_infos;

    constexpr size_t max_tries = 100;
    for (size_t try_no = 0;; ++try_no)
    {
        /// The current parts of the partitions.
        std::vector<std::pair<String, Strings>> parts_in_partitions;
        for (const auto & partition_id : partition_ids)
        {
            Strings names;
            auto code = zookeeper->tryGetChildren(getPartitionPath(partition_id), names);
            if (code == Coordination::Error::ZNONODE || names.empty())
                continue;
            if (code != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(code, getPartitionPath(partition_id));

            parts_in_partitions.emplace_back(partition_id, std::move(names));
        }

        if (parts_in_partitions.empty())
            return;

        PartEntry entry;
        entry.type = PartEntry::Type::Drop;
        entry.create_time = time(nullptr);
        entry.creator = replica_name;
        entry.detach = detach;

        auto get_markers = [&](Int64 block_number)
        {
            markers.clear();
            marker_infos.clear();
            for (const auto & [partition_id, names] : parts_in_partitions)
            {
                /// The marker covers all blocks of the partition that are allocated to this moment.
                MergeTreePartInfo marker_info(partition_id, 0, block_number, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
                marker_infos.push_back(marker_info);
                markers.push_back(marker_info.getPartNameAndCheckFormat(format_version));
            }
        };

        Int64 block_number = 0;
        size_t failed_request_index = 0;

        /// Replace all parts of the partitions with the markers. A block number is allocated,
        /// so all parts that are inserted before have lesser block numbers and all parts that are inserted later have greater block numbers.
        auto code = commitWithBlockNumbers(
            1,
            [&](Int64 allocated_block_number, Coordination::Requests & ops)
            {
                get_markers(allocated_block_number);
                for (size_t i = 0; i < parts_in_partitions.size(); ++i)
                {
                    const auto & [partition_id, names] = parts_in_partitions[i];
                    for (const auto & name : names)
                        ops.emplace_back(zkutil::makeRemoveRequest(getPartPath(partition_id, name), -1));
                    ops.emplace_back(zkutil::makeCreateRequest(getPartPath(partition_id, markers[i]), entry.toString(), zkutil::CreateMode::Persistent));
                }
            },
            [&](const zkutil::ZooKeeperPtr & keeper, Int64 allocated_block_number)
            {
                get_markers(allocated_block_number);
                String data;
                return keeper->tryGet(getPartPath(marker_infos[0], markers[0]), data) && PartEntry::parse(data).creator == replica_name;
            },
            block_number,
            failed_request_index);

        if (code == Coordination::Error::ZOK)
            break;

        /// A part was replaced or removed concurrently (for example, by a merge), try again.
        if (code != Coordination::Error::ZNONODE || try_no >= max_tries)
            throw Coordination::Exception::fromMessage(code, "Cannot remove parts from the common set of parts");
    }

    LOG_INFO(log, "Removed all parts in partitions {} from the common set of parts", fmt::join(partition_ids, ", "));

    removeBlocksOfRemovedParts(zookeeper, marker_infos);

    /// Remove the parts from this replica.
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        for (const auto & info : marker_infos)
            changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
    }
    syncWithKeeper(zookeeper);

    if (query_context->getSettingsRef()[Setting::alter_sync] >= 2)
        waitForDropMarkersOnReplicas(zookeeper, marker_infos, markers, query_context);
}

void StorageSimpleReplicatedMergeTree::waitForDropMarkersOnReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & marker_infos, const Strings & markers, ContextPtr query_context)
{
    const Int64 inactive_timeout_seconds = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    Stopwatch watch;

    while (true)
    {
        checkCanContinueWaiting(query_context);

        Strings replicas = zookeeper->getChildren(fs::path(zookeeper_path) / "replicas");
        NameSet unfinished_replicas;

        for (size_t i = 0; i < markers.size(); ++i)
        {
            String data;
            /// The marker is removed when it is processed by all replicas.
            if (!zookeeper->tryGet(getPartPath(marker_infos[i], markers[i]), data))
                continue;

            auto entry = PartEntry::parse(data);
            for (const auto & replica : replicas)
                if (!entry.hasReplica(replica))
                    unfinished_replicas.insert(replica);
        }

        if (unfinished_replicas.empty())
            return;

        bool has_active_unfinished_replica = false;
        for (const auto & replica : unfinished_replicas)
            if (zookeeper->exists(fs::path(zookeeper_path) / "replicas" / replica / "is_active"))
                has_active_unfinished_replica = true;

        if (!has_active_unfinished_replica && inactive_timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(inactive_timeout_seconds))
            throw Exception(ErrorCodes::UNFINISHED,
                "The data is removed, but some replicas are inactive right now: {}. They will remove the data when they become active",
                fmt::join(unfinished_replicas, ", "));

        sleepForMilliseconds(100);
    }
}

void StorageSimpleReplicatedMergeTree::dropPartImpl(const String & part_name, bool detach, bool throw_if_noop, ContextPtr query_context)
{
    assertNotReadonly();
    auto zookeeper = getZooKeeper();

    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const String part_path = getPartPath(info, part_name);

    /// The marker covers exactly the blocks of the part.
    MergeTreePartInfo marker_info(info.getPartitionId(), info.min_block, info.max_block, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
    const String marker = marker_info.getPartNameAndCheckFormat(format_version);

    PartEntry entry;
    entry.type = PartEntry::Type::Drop;
    entry.create_time = time(nullptr);
    entry.creator = replica_name;
    entry.detach = detach;

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(part_path, -1));
    ops.emplace_back(zkutil::makeCreateRequest(getPartPath(marker_info, marker), entry.toString(), zkutil::CreateMode::Persistent));

    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNONODE)
    {
        if (throw_if_noop)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                "There is no part {} in the table: it does not exist, or it is replaced by another part (for example, it was merged)", part_name);
        return;
    }

    zkutil::KeeperMultiException::check(code, ops, responses);

    LOG_INFO(log, "Removed part {} from the common set of parts", part_name);

    removeBlocksOfRemovedParts(zookeeper, {marker_info});

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
    }
    syncWithKeeper(zookeeper);

    if (query_context->getSettingsRef()[Setting::alter_sync] >= 2)
        waitForDropMarkersOnReplicas(zookeeper, {marker_info}, {marker}, query_context);
}

void StorageSimpleReplicatedMergeTree::processDropMarkers(const zkutil::ZooKeeperPtr & zookeeper, const Strings & markers)
{
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    for (const auto & marker : markers)
    {
        const auto marker_info = MergeTreePartInfo::fromPartName(marker, format_version);

        String data;
        if (!zookeeper->tryGet(getPartPath(marker_info, marker), data))
            continue;

        auto entry = PartEntry::parse(data);

        DataPartsVector parts_to_remove;
        {
            std::lock_guard lock(state_mutex);

            /// After that, no part inside the range can be added to the working set.
            removed_ranges[marker_info.getPartitionId()].emplace_back(marker_info.min_block, marker_info.max_block);

            /// New parts are added to the working set only while `state_mutex` is locked,
            /// so the set of the parts inside the range does not change until the parts are removed.
            for (const auto & part : getDataPartsVectorInPartitionForInternalUsage(DataPartState::Active, marker_info.getPartitionId()))
                if (marker_info.contains(part->info))
                    parts_to_remove.push_back(part);

            if (entry.detach)
            {
                for (const auto & part : parts_to_remove)
                {
                    String part_dir = part->getDataPartStorage().getPartDirectory();
                    LOG_INFO(log, "Detaching {}", part_dir);
                    auto holder = getTemporaryPartDirectoryHolder(String(DETACHED_DIR_NAME) + "/" + part_dir);
                    part->makeCloneInDetached("", metadata_snapshot, /*disk_transaction=*/ {});
                }
            }

            removePartsFromWorkingSet(NO_TRANSACTION_RAW, parts_to_remove, /*clear_without_timeout=*/ true);

            for (auto it = missing_parts.begin(); it != missing_parts.end();)
            {
                if (!it->second.is_processing && marker_info.contains(it->second.info))
                    it = missing_parts.erase(it);
                else
                    ++it;
            }
        }

        if (!parts_to_remove.empty())
            LOG_INFO(log, "Removed {} parts inside the removed range {}", parts_to_remove.size(), marker);

        /// Tell that the replica has removed the parts. When all replicas have done it, the marker is removed.
        registerReplicaForPart(zookeeper, marker_info, marker, {});

        std::lock_guard lock(state_mutex);
        processed_drop_markers.insert(marker);
    }

    /// Delete the removed parts from disk and remove the markers that are processed by all replicas.
    cleanup_task->schedule();
}

void StorageSimpleReplicatedMergeTree::dropPartsNoWaitNoThrow(const Strings & part_names)
{
    for (const auto & part_name : part_names)
    {
        try
        {
            dropPartImpl(part_name, /*detach=*/ false, /*throw_if_noop=*/ false, getContext());
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot remove part {}", part_name));
        }
    }
}

void StorageSimpleReplicatedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    dropPartImpl(part_name, detach, /*throw_if_noop=*/ true, query_context);
}

void StorageSimpleReplicatedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    assertNotReadonly();

    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
    {
        auto zookeeper = getZooKeeper();
        dropPartsInPartitions(zookeeper->getChildren(fs::path(zookeeper_path) / "parts"), detach, query_context);
    }
    else
    {
        dropPartsInPartitions({getPartitionIDFromQuery(partition, query_context)}, detach, query_context);
    }
}

void StorageSimpleReplicatedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder &)
{
    assertNotReadonly();
    auto zookeeper = getZooKeeper();
    dropPartsInPartitions(zookeeper->getChildren(fs::path(zookeeper_path) / "parts"), /*detach=*/ false, query_context);
}

}
