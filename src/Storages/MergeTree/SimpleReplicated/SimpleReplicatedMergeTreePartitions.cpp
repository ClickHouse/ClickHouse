#include <Storages/StorageSimpleReplicatedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/PartitionCommands.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <base/sleep.h>

#include <boost/algorithm/string/replace.hpp>

namespace ProfileEvents
{
    extern const Event QuorumParts;
    extern const Event QuorumWaitMicroseconds;
    extern const Event QuorumFailedInserts;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsMilliseconds insert_quorum_timeout;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
}

namespace FailPoints
{
    extern const char simple_replicated_merge_tree_fail_after_registering_duplicate[];
    extern const char simple_replicated_merge_tree_insert_fail_after_commit[];
    extern const char simple_replicated_merge_tree_insert_pause_after_commit[];
    extern const char simple_replicated_merge_tree_insert_stop_after_commit[];
    extern const char simple_replicated_merge_tree_insert_lose_parts_after_commit[];
    extern const char simple_replicated_merge_tree_insert_fail_between_parts[];
    extern const char simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum[];
    extern const char simple_replicated_merge_tree_pause_after_registering_duplicate[];
    extern const char simple_replicated_merge_tree_pause_before_processing_removed_ranges[];
    extern const char simple_replicated_merge_tree_pause_before_quorum_of_duplicates[];
    extern const char simple_replicated_merge_tree_pause_before_removing_blocks[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int DUPLICATE_DATA_PART;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int TIMEOUT_EXCEEDED;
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

size_t StorageSimpleReplicatedMergeTree::getInsertQuorum(const zkutil::ZooKeeperPtr & zookeeper, const ContextPtr & query_context) const
{
    const auto & insert_quorum = query_context->getSettingsRef()[Setting::insert_quorum];
    if (!insert_quorum.is_auto && insert_quorum.valueOr(0) <= 1)
        return 0;

    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    const size_t quorum = insert_quorum.is_auto ? replicas.size() / 2 + 1 : insert_quorum.valueOr(0);

    if (quorum > 1)
    {
        /// The quorum inserts are not serialized: there is no record of a pending quorum that another `INSERT` could check.
        /// The query is rejected before anything is written, instead of committing the data that the setting promises to reject.
        if (!query_context->getSettingsRef()[Setting::insert_quorum_parallel])
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "An INSERT with a quorum and `insert_quorum_parallel = 0` is not supported by the table engine {}, "
                "the quorum inserts are always parallel", getName());

        size_t active_replicas = getActiveReplicas(zookeeper).size();
        if (active_replicas < quorum)
            throw Exception(ErrorCodes::TOO_FEW_LIVE_REPLICAS,
                "Number of alive replicas ({}) is less than requested quorum ({}/{})", active_replicas, quorum, replicas.size());
    }

    return quorum;
}

std::vector<Strings> StorageSimpleReplicatedMergeTree::commitNewParts(
    std::vector<NewPart> & parts, Int64 metadata_version_to_check, ContextPtr query_context, const NameSet & blocks_of_removed_parts)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::commitNewParts");
    if (parts.empty())
        return {};

    assertCanWrite();
    auto zookeeper = getZooKeeper();

    const auto & query_settings = query_context->getSettingsRef();

    /// The node of a block is created by the transaction once. The callers remove the duplicates inside a query in advance:
    /// they would look like a conflict with a block that does not exist, see below.
    {
        NameSet all_block_ids;
        for (const auto & new_part : parts)
        {
            /// Such a part is visible for the queries under the name of another part, and nothing can be changed in it.
            if (new_part.is_stored_as_existing_part)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} is already in the table, it cannot be added as a new part", new_part.part->name);

            for (const auto & block_id : new_part.block_ids)
                if (!all_block_ids.insert(block_id).second)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The block {} is added to the table more than once by the same query", block_id);
        }
    }

    /// The number of replicas that have to confirm that they have the parts.
    const size_t quorum = getInsertQuorum(zookeeper, query_context);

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

    /// Nothing must be dropped or renamed in the table since the parts were written, see `incompatible_alter`.
    Int32 incompatible_alter_version_to_check = -1;
    if (metadata_version_to_check >= 0)
    {
        std::lock_guard lock(state_mutex);

        if (metadata_version_to_check < last_incompatible_alter_metadata_version)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "A column, an index or a projection was dropped or renamed while the data was being written. The INSERT has to be repeated");

        /// It happens for a short time after the table is attached, if the structure of the table was changed while it was detached.
        if (incompatible_alter_node_version < 0)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The replica has not applied the latest structure of the table from Keeper yet. The INSERT has to be repeated");

        incompatible_alter_version_to_check = incompatible_alter_node_version;
    }

    /// The transaction that adds the parts to the common set of parts allocates their block numbers and registers the replica
    /// as having them. The names of the parts have the block numbers, so the parts are moved to their places on the disks
    /// of the replica right after the transaction, and then they are made visible for the queries. If the replica stops in between,
    /// or if the query fails, the replica is registered for the parts whose data is in the temporary directories of the query:
    /// the data is not removed, and the parts are moved to their places later, see `restoreInsertedPartsOnStart`.
    /// Only if the data was lost with a failure of the server (the data of an `INSERT` is not synced to the disk by default),
    /// the replica is registered for a part that it does not have: the query has not finished, and such a part is removed
    /// from the common set, see `removeLostInsertedPart`.
    /// While the parts are not visible, they must not be considered lost: the query is counted in `commits_with_unknown_part_names`
    /// from the moment before the transaction is sent until the names are known, and then the names are in `parts_being_committed`.
    bool are_names_unknown = false;
    SCOPE_EXIT({
        std::lock_guard lock(state_mutex);
        if (are_names_unknown)
            --commits_with_unknown_part_names;
        for (const auto & name : new_names)
        {
            parts_being_committed.erase(name);
            parts_being_moved_to_their_places.erase(name);
        }
        /// For `waitForPartBeingAdded`.
        state_changed.notify_all();
    });

    /// For every request: the index of the part and the index of the block identifier, or -1 if the request is not about a block identifier.
    /// `REMOVAL_OF_BLOCK` instead of the index of the block identifier is for the removal of the node of a block that refers to a removed part.
    static constexpr ssize_t REMOVAL_OF_BLOCK = -2;
    std::vector<std::pair<ssize_t, ssize_t>> request_origins;

    /// The part as it will be in the table, without the block number.
    auto get_new_info = [&](size_t i)
    {
        auto info = parts[i].part->info;
        if (parts[i].reset_mutation)
            info.mutation = 0;
        if (parts[i].reset_level)
        {
            /// A part attached from `detached` has unknown provenance: for a non-ordinary merging mode a level above zero
            /// does not guarantee collapsed rows, but `FINAL` takes a single part with such a level as merged. See issue #109674.
            info.level = 0;
            info.use_legacy_max_level = false;
        }
        return info;
    };

    /// The names with a placeholder instead of the block number, as they are in the requests of the last transaction.
    std::vector<String> names_with_placeholder(parts.size());
    String placeholder_of_names;

    /// The parts as they are before they are renamed: a part is returned to this state
    /// if the query fails before the part is visible.
    std::vector<TemporaryPartState> temporary_states;
    temporary_states.reserve(parts.size());
    for (const auto & new_part : parts)
        temporary_states.emplace_back(new_part.part);

    /// A transaction for every part: a part can be removed with its range of blocks right after it is added to the common set.
    /// A transaction that is finished is released at once (the part is visible for the queries, or it is removed with its range):
    /// such a part is not a temporary part anymore, and it must not be touched if the query fails after that.
    std::vector<std::unique_ptr<Transaction>> transactions;

    auto return_parts_to_temporary_state = [&]
    {
        for (size_t i = 0; i < transactions.size(); ++i)
            if (transactions[i])
                returnPartToTemporaryState(parts[i].part, *transactions[i], temporary_states[i]);
        transactions.clear();
    };

    /// As if the server was stopped right after the parts were committed to Keeper, and the data of the parts was not on the disk yet
    /// (the data of an INSERT is not synced to the disk by default). The fail point remains enabled until it is disabled:
    /// it is checked again if the query commits its parts once more.
    bool lose_parts = false;
    fiu_do_on(FailPoints::simple_replicated_merge_tree_insert_lose_parts_after_commit, { lose_parts = true; });

    /// The replica is registered for the parts, or it can be: the transaction is committed, or its result is unknown
    /// (the connection with Keeper was lost, and the replica could not find out whether the transaction was committed).
    /// If the query fails after that, the parts of an `INSERT` that are still temporary parts are not removed with the query:
    /// a replica does not remove the data of a part that it is registered for. The replica keeps them and moves them
    /// to their places later, see `restoreInsertedPartsOnStart`. It is done after the parts are returned to the temporary state.
    bool is_committed = false;
    bool is_result_unknown = false;
    Int64 first_block_number = 0;
    SCOPE_EXIT_MEMORY_SAFE({
        if ((is_committed || is_result_unknown) && !lose_parts)
            keepInterruptedInsertedParts(parts, headers, is_committed ? std::optional<Int64>(first_block_number) : std::nullopt);
    });

    /// If the query fails, the parts are returned to their state instead of being removed by the destructors of the transactions:
    /// a part that is being attached remains in the `detached` directory.
    SCOPE_EXIT_MEMORY_SAFE({ return_parts_to_temporary_state(); });

    size_t failed_request_index = 0;

    auto code = commitWithBlockNumbers(
        parts.size(),
        [&](size_t i, const String & placeholder, Coordination::Requests & ops)
        {
            if (i == 0)
            {
                request_origins.clear();
                placeholder_of_names = placeholder;

                /// It is called with `commit_mutex` locked, right before the transaction is sent,
                /// so only one query of the replica is counted at a time.
                if (!are_names_unknown)
                {
                    std::lock_guard lock(state_mutex);
                    ++commits_with_unknown_part_names;
                    are_names_unknown = true;
                }
            }

            auto info = get_new_info(i);
            info.min_block = 0;
            info.max_block = 0;
            const String name_with_zero = parts[i].part->getNewName(info);
            info.min_block = 1;
            info.max_block = 1;
            names_with_placeholder[i] = makeNameWithPlaceholder(name_with_zero, parts[i].part->getNewName(info), placeholder);

            PartEntry entry;
            entry.type = PartEntry::Type::Insert;
            entry.create_time = create_time;
            entry.creator = replica_name;
            entry.block_ids = parts[i].block_ids;
            entry.part_header = headers[i];
            entry.replicas.push_back(replica_name);

            ops.emplace_back(zkutil::makeCreateRequest(
                getPartPath(info.getPartitionId(), names_with_placeholder[i]), entry.toString(), zkutil::CreateMode::Persistent));
            request_origins.emplace_back(i, -1);

            for (size_t j = 0; j < parts[i].block_ids.size(); ++j)
            {
                const String block_path = zkutil::joinZooKeeperPath(zookeeper_path, "blocks", parts[i].block_ids[j]);

                /// The node of a block that refers to a removed part is replaced. It is checked here once more, and the transaction
                /// checks that it replaces the node that was read: an INSERT of the same data on another replica can replace the node
                /// in the meantime, or the node can be removed by the cleanup and created again. Such a node has the version
                /// of a new node, so the transaction of its creation is checked.
                if (blocks_of_removed_parts.contains(parts[i].block_ids[j]))
                {
                    String existing_part_name;
                    Coordination::Stat block_stat;
                    if (zookeeper->tryGet(block_path, existing_part_name, &block_stat))
                    {
                        auto existing_info = MergeTreePartInfo::tryParsePartName(existing_part_name, format_version);
                        if (existing_info && isPartRemovedFromCommonSet(zookeeper, *existing_info))
                        {
                            Coordination::Stat stat_to_check{
                                .czxid = block_stat.czxid,
                                .mzxid = -1,
                                .ctime = -1,
                                .mtime = -1,
                                .version = -1,
                                .cversion = -1,
                                .aversion = -1,
                                .ephemeralOwner = -1,
                                .dataLength = -1,
                                .numChildren = -1,
                                .pzxid = -1,
                            };
                            ops.emplace_back(zkutil::makeCheckRequest(block_path, /*version=*/ -1, /*not_exists=*/ false, std::move(stat_to_check)));
                            request_origins.emplace_back(i, REMOVAL_OF_BLOCK);
                            ops.emplace_back(zkutil::makeRemoveRequest(block_path, -1));
                            request_origins.emplace_back(i, REMOVAL_OF_BLOCK);
                        }
                    }
                }

                ops.emplace_back(zkutil::makeCreateRequest(block_path, names_with_placeholder[i], zkutil::CreateMode::Persistent));
                request_origins.emplace_back(i, j);
            }

            if (i + 1 == parts.size() && incompatible_alter_version_to_check >= 0)
            {
                ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "incompatible_alter"), incompatible_alter_version_to_check));
                request_origins.emplace_back(-1, -1);
            }
        },
        first_block_number,
        failed_request_index,
        &is_result_unknown);

    is_committed = code == Coordination::Error::ZOK;

    if (code != Coordination::Error::ZOK)
    {
        /// The parts are not added to the common set: they are temporary parts as before.
        if (are_names_unknown)
        {
            std::lock_guard lock(state_mutex);
            --commits_with_unknown_part_names;
            are_names_unknown = false;
            state_changed.notify_all();
        }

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
                    paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "blocks", block_id));

                auto responses = zookeeper->exists(paths);
                for (size_t j = 0; j < paths.size(); ++j)
                    if (responses[j].error == Coordination::Error::ZOK)
                        conflicts[i].push_back(parts[i].block_ids[j]);
            }

            /// The block could be removed in the meantime (by the cleanup or with the removal of its partition), then try again.
            if (std::ranges::all_of(conflicts, [](const Strings & ids) { return ids.empty(); }))
                return commitNewParts(parts, metadata_version_to_check, query_context);

            /// The new parts are skipped as duplicates only if the data of the earlier inserts is not lost.
            NameSet new_blocks_of_removed_parts;
            UnorderedMapWithMemoryTracking<String, String> parts_of_blocks;
            const bool are_duplicates = ensureDuplicatesAreNotLost(
                zookeeper, parts, headers, conflicts, new_blocks_of_removed_parts, parts_of_blocks, query_context);

            /// The blocks that refer to the removed parts are not duplicates: their data is inserted again.
            if (!new_blocks_of_removed_parts.empty())
                for (auto & block_ids : conflicts)
                    std::erase_if(block_ids, [&](const String & block_id) { return new_blocks_of_removed_parts.contains(block_id); });

            /// A part that was stored as the part of its blocks is in the table: all its blocks are duplicates,
            /// whatever has happened to the blocks after that.
            bool has_stored_parts = false;
            for (size_t i = 0; i < parts.size(); ++i)
            {
                if (parts[i].is_stored_as_existing_part)
                {
                    conflicts[i] = parts[i].block_ids;
                    has_stored_parts = true;
                }
            }

            if (has_stored_parts && !are_duplicates)
            {
                /// The other blocks are not checked to the end: the parts of some of them were removed or have to be inserted again.
                /// The caller skips the parts that are already in the table and commits the rest of the data again,
                /// so the other blocks are checked again.
                for (size_t i = 0; i < parts.size(); ++i)
                    if (!parts[i].is_stored_as_existing_part)
                        conflicts[i].clear();
            }

            /// If there are other duplicates, they are returned: the caller commits the rest of the data again,
            /// and the blocks that refer to the removed parts are found again and replaced by that transaction.
            const bool has_duplicates = std::ranges::any_of(conflicts, [](const Strings & ids) { return !ids.empty(); });
            if (!has_stored_parts && (!are_duplicates || !has_duplicates))
                return commitNewParts(parts, metadata_version_to_check, query_context, new_blocks_of_removed_parts);

            if (quorum > 1)
            {
                /// A repeated INSERT does not succeed until the data of the earlier INSERT is on the requested number of replicas:
                /// the earlier INSERT could have failed while it was waiting for the quorum.
                /// The parts are the ones that the duplicates were checked against, see `ensureDuplicatesAreNotLost`.
                /// The nodes of the blocks are not read again: the cleanup can remove an old block at any moment,
                /// and then its part would not be waited for.
                Strings existing_parts;
                auto add_existing_part = [&](const String & part_name)
                {
                    if (std::ranges::find(existing_parts, part_name) == existing_parts.end())
                        existing_parts.push_back(part_name);
                };

                for (size_t i = 0; i < parts.size(); ++i)
                {
                    /// The part has the name of the part of its blocks.
                    if (parts[i].is_stored_as_existing_part)
                    {
                        add_existing_part(parts[i].part->name);
                        continue;
                    }

                    for (const auto & block_id : conflicts[i])
                    {
                        auto it = parts_of_blocks.find(block_id);
                        if (it == parts_of_blocks.end())
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "The part of the block {} is not known", block_id);
                        add_existing_part(it->second);
                    }
                }

                FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_quorum_of_duplicates);

                if (!existing_parts.empty())
                    waitForQuorum(zookeeper, existing_parts, quorum, query_settings[Setting::insert_quorum_timeout].totalMilliseconds(), query_context);
            }

            return conflicts;
        }

        /// The node of a block that refers to a removed part was removed or replaced in the meantime, try again.
        if ((code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION) && block_index == REMOVAL_OF_BLOCK)
            return commitNewParts(parts, metadata_version_to_check, query_context);

        if (code == Coordination::Error::ZBADVERSION && part_index < 0)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "A column, an index or a projection was dropped or renamed while the data was being written. The INSERT has to be repeated");

        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::ABORTED, "Cannot add parts to the table: its structure in Keeper was removed");

        throw Coordination::Exception::fromMessage(code, "Cannot add parts to the common set of parts");
    }

    /// The other replicas and the queries of this replica can see the parts in the common set from this moment,
    /// while the parts are not in the working set of this replica yet.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_insert_pause_after_commit);

    /// As if the server was stopped at this moment: the query fails, and the data of its parts stays in the temporary directories,
    /// while the replica is registered for the parts. They are moved to their places when the replica starts again,
    /// see `restoreInsertedPartsOnStart`.
    fiu_do_on(FailPoints::simple_replicated_merge_tree_insert_stop_after_commit,
    {
        for (auto & new_part : parts)
            new_part.part->is_temp = false;
        throw Exception(ErrorCodes::FAULT_INJECTED,
            "Injected fault: the query is stopped after its transaction in Keeper, its parts are in the temporary directories");
    });

    /// The parts are in the common set of parts, and the replica is registered for them. Nothing fails here because of a memory limit:
    /// a part that is not moved to its place is lost by the replica.
    {
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

        /// The names are known now.
        {
            std::lock_guard lock(state_mutex);

            for (size_t i = 0; i < parts.size(); ++i)
            {
                auto info = get_new_info(i);
                info.min_block = first_block_number + static_cast<Int64>(i);
                info.max_block = info.min_block;
                new_infos[i] = info;
                new_names[i] = parts[i].part->getNewName(info);
                parts_being_committed.insert(new_names[i]);
                parts_being_moved_to_their_places.insert(new_names[i]);
            }

            --commits_with_unknown_part_names;
            are_names_unknown = false;
            state_changed.notify_all();
        }

        /// The names in Keeper are made by Keeper from the names with the placeholder.
        for (size_t i = 0; i < parts.size(); ++i)
        {
            String name_in_keeper = names_with_placeholder[i];
            boost::replace_all(name_in_keeper, placeholder_of_names, toString(new_infos[i].min_block));
            if (name_in_keeper != new_names[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The part {} is added to the common set of parts with another name: {}", new_names[i], name_in_keeper);
        }

        /// The parts are temporary parts, and they are removed with the query.
        if (lose_parts)
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault: the parts are committed to Keeper, but the replica has lost them");

        /// Move the parts to their places on the disks of the replica.
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto & part = parts[i].part;
            part->info = new_infos[i];
            part->setName(new_names[i]);

            transactions.push_back(std::make_unique<Transaction>(*this, NO_TRANSACTION_RAW));
            {
                auto parts_lock = lockParts();
                if (hasPartWithBlockNumbersOf(new_infos[i], parts_lock))
                    throw Exception(ErrorCodes::DUPLICATE_DATA_PART,
                        "The replica has a part with the block number {} that was allocated in Keeper just now for the part {}. "
                        "It can happen if the state of Keeper was replaced with an older one", new_infos[i].min_block, new_names[i]);

                renameTempPartAndAdd(part, *transactions.back(), parts_lock, /*rename_in_transaction=*/ true);
            }
            /// The directory is renamed without the lock.
            transactions.back()->renameParts();

            /// The part can be sent to the other replicas.
            {
                std::lock_guard lock(state_mutex);
                parts_being_moved_to_their_places.erase(new_names[i]);
                state_changed.notify_all();
            }
        }
    }

    /// The parts are in the common set of parts, and they are on the disks of the replica. Make them visible for the queries.
    Strings added_parts;
    added_parts.reserve(parts.size());
    bool has_removed_parts = false;
    /// The parts whose range was detached (`DETACH PARTITION`, `DETACH PART`) after they were committed to Keeper:
    /// the marker was processed while they were not visible, so it did not copy them to `detached`, and the query does it.
    std::vector<size_t> parts_to_detach;
    {
        /// All parts have to be made visible, so the query does not fail here because of a memory limit.
        /// If it fails for another reason, the parts that are already visible stay as they are, and the rest of the parts
        /// are returned to the temporary state and kept: they are moved to their places later, see `keepInterruptedInsertedParts`.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

        /// The mutex is locked while the parts are being made visible, so it cannot happen
        /// after the removal of their range was processed, see `processDropMarkers`.
        std::lock_guard state_lock(state_mutex);
        auto parts_lock = lockParts();

        for (size_t i = 0; i < parts.size(); ++i)
        {
            if (isInRemovedRange(new_infos[i]))
            {
                /// The partition was removed right after the part was inserted.
                LOG_INFO(log, "Part {} was removed by a concurrent query right after it was inserted", new_names[i]);
                has_removed_parts = true;

                /// The part is copied without the mutexes, and then it is removed. Nothing can add it to the working set
                /// in the meantime: its range is removed.
                if (isDetachedByRemovedRange(new_infos[i]))
                {
                    parts_to_detach.push_back(i);
                    continue;
                }

                transactions[i]->rollback(&parts_lock);
                transactions[i].reset();
                continue;
            }

            /// The query fails when one of its parts is already visible.
            if (i > 0)
            {
                fiu_do_on(FailPoints::simple_replicated_merge_tree_insert_fail_between_parts,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault: the query has failed when one of its parts was already visible");
                });
            }

            /// The name is remembered before the part is made visible, so nothing can fail between the commit of the transaction
            /// and its release.
            added_parts.push_back(new_names[i]);

            /// Note: the part is not added to `common_parts` here. It will get there when the partition is listed from Keeper,
            /// along with all parts that were inserted before it by other replicas, see the comment in the header.
            transactions[i]->commit(parts_lock);
            transactions[i].reset();
        }

        /// For `waitForPartBeingAdded`.
        state_changed.notify_all();
    }

    if (!parts_to_detach.empty())
    {
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        for (size_t i : parts_to_detach)
        {
            const auto & part = parts[i].part;
            String part_dir = part->getDataPartStorage().getPartDirectory();
            LOG_INFO(log, "Detaching {}, which was inserted right before its range was detached", part_dir);
            {
                auto holder = getTemporaryPartDirectoryHolder(String(DETACHED_DIR_NAME) + "/" + part_dir);
                part->makeCloneInDetached("", metadata_snapshot, /*disk_transaction=*/ {});
            }
            transactions[i]->rollback();
            transactions[i].reset();
        }
    }
    transactions.clear();

    /// The query fails after its parts are committed, for example, while it is waiting for the quorum. The replica has the parts.
    fiu_do_on(FailPoints::simple_replicated_merge_tree_insert_fail_after_commit,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault: the query has failed after its parts were committed");
    });

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        for (const auto & info : new_infos)
            changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
    }
    sync_task->schedule();

    /// The removal (`DROP PARTITION`, `DROP PART`, `TRUNCATE`) does not tell whether the parts were on enough replicas,
    /// so the INSERT is not reported as successful, as in `waitForQuorum`.
    if (quorum > 1 && has_removed_parts)
    {
        ProfileEvents::increment(ProfileEvents::QuorumFailedInserts);
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "The data is inserted, but it is unknown whether the quorum of {} replicas is reached: "
            "the inserted parts were removed before the quorum was reached. The other replicas will get the data later",
            quorum);
    }

    if (quorum > 1 && !added_parts.empty())
        waitForQuorum(zookeeper, added_parts, quorum, query_settings[Setting::insert_quorum_timeout].totalMilliseconds(), query_context);

    return {};
}

bool StorageSimpleReplicatedMergeTree::ensureDuplicatesAreNotLost(
    const zkutil::ZooKeeperPtr & zookeeper,
    std::vector<NewPart> & parts,
    const std::vector<String> & headers,
    const std::vector<Strings> & conflicts,
    NameSet & blocks_of_removed_parts,
    UnorderedMapWithMemoryTracking<String, String> & parts_of_blocks,
    ContextPtr query_context)
{
    /// A replica registers itself for an inserted part by the transaction that creates the part in the common set.
    /// The part is on the disk of the replica by that time, but the replica can lose it: the data of an INSERT is not synced
    /// to the disk by default, so the part does not survive a failure of the whole server. Then nobody has the part,
    /// and the part is removed from the common set along with its blocks when the replica finds it out.
    /// An INSERT of the same data must not be skipped as a duplicate in the meantime: its data would be lost.
    /// So a duplicate is skipped only if this replica has the part that the block was inserted with (or a part that covers it),
    /// or if that part is already replaced by a merge or a mutation (they are assigned by a replica that has the part) or removed.

    const UInt64 timeout_ms = query_context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds();
    Stopwatch watch;
    bool sync_is_requested = false;

    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// The part that the replica has to obtain from another replica, and the replica that has created it.
        String part_to_wait;
        String creator_of_part_to_wait;
        std::unordered_set<String> partitions_to_sync;

        /// The blocks are read again on every attempt.
        parts_of_blocks.clear();

        for (size_t i = 0; i < parts.size(); ++i)
        {
            /// A part that is already stored as the part of its blocks is not checked again: the replica has had the data,
            /// and the part is not a new part that could be inserted again.
            if (conflicts[i].empty() || parts[i].is_stored_as_existing_part)
                continue;

            std::vector<String> block_paths;
            for (const auto & block_id : conflicts[i])
                block_paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "blocks", block_id));

            /// The parts that the blocks were inserted with, and the blocks of every part.
            std::map<String, Strings> existing_parts;
            auto block_responses = zookeeper->tryGet(block_paths);
            for (size_t j = 0; j < block_paths.size(); ++j)
            {
                /// The block was removed in the meantime, it is not a duplicate anymore.
                if (block_responses[j].error == Coordination::Error::ZNONODE)
                    return false;

                if (block_responses[j].error != Coordination::Error::ZOK)
                    throw Coordination::Exception::fromPath(block_responses[j].error, block_paths[j]);

                existing_parts[block_responses[j].data].push_back(conflicts[i][j]);
                parts_of_blocks[conflicts[i][j]] = block_responses[j].data;
            }

            for (const auto & [existing_part_name, block_ids_of_existing_part] : existing_parts)
            {
                const auto existing_info = MergeTreePartInfo::fromPartName(existing_part_name, format_version);
                const String existing_part_path = getPartPath(existing_info, existing_part_name);

                /// The common set of parts is checked first: the part of the block can be removed from the common set
                /// while this replica still has it, because the replica has not processed the removal yet.
                String data;
                Coordination::Stat stat;
                if (!zookeeper->tryGet(existing_part_path, data, &stat))
                {
                    /// If the part is replaced by the result of a merge or a mutation, its data is in the part that contains it,
                    /// and the block is a duplicate.
                    if (!isPartRemovedFromCommonSet(zookeeper, existing_info))
                        continue;

                    /// Otherwise the part was removed, and its data can be inserted again. It was removed as a lost part
                    /// or along with its range of blocks. The blocks are removed after the parts in both cases,
                    /// and the removal could be interrupted in between.
                    /// The blocks are replaced by the transaction that commits the new parts.
                    blocks_of_removed_parts.insert(block_ids_of_existing_part.begin(), block_ids_of_existing_part.end());
                    continue;
                }

                /// The usual case: the replica has the part.
                if (getActiveContainingPart(existing_info))
                    continue;

                auto entry = PartEntry::parse(data);
                if (entry.type != PartEntry::Type::Insert)
                    continue;

                /// The order is important: a query removes the name from `parts_being_committed` after it has added the part to the working set.
                bool is_being_obtained = false;
                {
                    std::lock_guard lock(state_mutex);
                    is_being_obtained = mayBeBeingCommitted(existing_part_name) || currently_fetching_parts.contains(existing_part_name);
                }

                if (getActiveContainingPart(existing_info))
                    continue;

                if (!is_being_obtained)
                {
                    /// The part can be already written by another replica to the storage of this replica.
                    if (tryUseExistingLocalPart(zookeeper, existing_info, existing_part_name))
                        continue;

                    /// The query that has inserted the part on this replica has failed before it has moved the part to its place,
                    /// and the part is kept in its temporary directory: it is not lost.
                    if (entry.hasReplica(replica_name) && tryRestoreInterruptedInsertedPart(existing_info, existing_part_name, entry.part_header))
                        continue;

                    const bool nobody_else_is_registered = std::ranges::all_of(entry.replicas, [&](const String & replica) { return replica == replica_name; });

                    if (entry.creator == replica_name && nobody_else_is_registered)
                    {
                        /// The part was inserted by this replica, but the replica does not have it, and nobody could fetch it.
                        LOG_WARNING(log, "The part {} was inserted by this replica, but the replica does not have it and nobody else has it. "
                            "Removing it from the common set of parts, the data will be inserted again", existing_part_name);

                        removeLostInsertedPart(zookeeper, existing_info, existing_part_name, stat.version);
                        return false;
                    }

                    /// If the new part contains exactly the data of the existing part, it is stored on this replica under the name
                    /// of the existing part. It does not require the replica that has inserted the data to be available.
                    /// The replicas can compress the data differently, so the headers are compared in the same way
                    /// as when a replica registers itself for a part: by the checksums of the uncompressed data.
                    auto sorted_block_ids = [](Strings block_ids)
                    {
                        std::sort(block_ids.begin(), block_ids.end());
                        return block_ids;
                    };

                    const bool is_the_same_part = existing_parts.size() == 1
                        && sorted_block_ids(entry.block_ids) == sorted_block_ids(parts[i].block_ids)
                        && arePartHeadersEqual(entry.part_header, headers[i])
                        && !getPartIfExists(existing_info, {DataPartState::PreActive, DataPartState::Outdated, DataPartState::Deleting});

                    bool can_store = false;
                    if (is_the_same_part)
                    {
                        std::lock_guard lock(state_mutex);
                        can_store = currently_fetching_parts.insert(existing_part_name).second;
                    }

                    if (can_store)
                    {
                        SCOPE_EXIT({
                            std::lock_guard lock(state_mutex);
                            currently_fetching_parts.erase(existing_part_name);
                        });

                        auto & part = parts[i].part;
                        const TemporaryPartState temporary_state(part);
                        part->info = existing_info;
                        part->setName(existing_part_name);

                        /// The part is moved to its place before the replica registers itself for it, as in `commitNewParts`,
                        /// and then it is made visible for the queries. If the part is removed from the common set in the meantime,
                        /// the block is not a duplicate anymore: the part is a temporary part again, and it is inserted under another name.
                        Transaction transaction(*this, NO_TRANSACTION_RAW);
                        bool is_committed = false;

                        /// If the part is not stored under the name of the existing part, also if the query fails here, the part is returned
                        /// to its state instead of being removed by the destructor of the transaction, as in `commitNewParts`.
                        SCOPE_EXIT_MEMORY_SAFE({
                            if (!is_committed)
                                returnPartToTemporaryState(part, transaction, temporary_state);
                        });

                        /// The part is made visible, unless its range is removed.
                        auto make_visible = [&]
                        {
                            /// The replica is registered for the part, so the part has to be made visible:
                            /// it does not fail here because of a memory limit, as in `commitNewParts`.
                            LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

                            std::lock_guard state_lock(state_mutex);
                            if (!isInRemovedRange(existing_info))
                            {
                                auto parts_lock = lockParts();
                                transaction.commit(parts_lock);
                                is_committed = true;
                                parts[i].is_stored_as_existing_part = true;
                            }
                            state_changed.notify_all();
                        };

                        /// A replica that is registered for a part has the part, see `registerReplicaForPart`. So when the request
                        /// that registers the replica is sent, the part is made visible, also if the query fails after that:
                        /// the request can fail with an unknown result. The part is not returned to the temporary state in this case:
                        /// the request that removes the registration could fail as well, and the registration is counted by the queries
                        /// that wait for the quorum and inherited by the result of a merge of the part. The data is a duplicate
                        /// of the part, so it is correct to keep it although the query fails.
                        /// The request that registers the replica is repeated then, see `parts_to_register`.
                        /// The part is not made visible only if its range is removed: the nodes of the parts inside a removed range
                        /// were removed along with the creation of its marker, so the replica is not registered. It is checked nevertheless.
                        bool may_be_registered = false;
                        SCOPE_EXIT_MEMORY_SAFE({
                            if (may_be_registered && !is_committed)
                            {
                                make_visible();
                                if (is_committed)
                                    registerReplicaForPartLater(existing_part_name);
                                else
                                    unregisterReplicaForPart(zookeeper, existing_info, existing_part_name);
                            }
                        });

                        /// The replica that has inserted the part is registered for it, and it can still have the part
                        /// in the temporary directory of its query. This replica can merge or mutate the part from now on,
                        /// so what identifies the data of the part is recorded for that replica before.
                        if (entry.creator != replica_name && entry.hasReplica(entry.creator))
                            rememberPartToConfirm(zookeeper, existing_part_name, entry);

                        if (renamePartToItsPlace(part, transaction)
                            && registerReplicaForPart(zookeeper, existing_info, existing_part_name, headers[i], &may_be_registered))
                        {
                            /// The part can be replaced with the result of a merge at this moment.
                            FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_after_registering_duplicate);

                            fiu_do_on(FailPoints::simple_replicated_merge_tree_fail_after_registering_duplicate,
                            {
                                throw Exception(ErrorCodes::FAULT_INJECTED,
                                    "Injected fault: the query has failed after the replica has registered itself for the part of a duplicate");
                            });

                            make_visible();
                        }

                        if (!is_committed)
                        {
                            /// The range of the part is removed. An error of this request is an error of the query.
                            if (may_be_registered)
                            {
                                may_be_registered = false;
                                unregisterReplicaForPart(zookeeper, existing_info, existing_part_name);
                            }
                            return false;
                        }

                        LOG_INFO(log, "The inserted data is a duplicate of the part {} that was inserted by replica {}. "
                            "The replica did not have that part, so the data is stored as that part", existing_part_name, entry.creator);
                        continue;
                    }
                }

                part_to_wait = existing_part_name;
                creator_of_part_to_wait = entry.creator;
                partitions_to_sync.insert(existing_info.getPartitionId());
            }
        }

        if (part_to_wait.empty())
            return true;

        if (watch.elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The inserted data is a duplicate of the data in part {} that was inserted by replica {}, but this replica "
                "could not obtain that part in {} ms, so it cannot confirm that the data is not lost. The query has to be repeated",
                part_to_wait, creator_of_part_to_wait, timeout_ms);

        /// The part will be fetched by a background task.
        if (!sync_is_requested)
        {
            {
                std::lock_guard lock(changes_in_keeper->mutex);
                changes_in_keeper->parts_in_partitions.insert(partitions_to_sync.begin(), partitions_to_sync.end());
            }
            sync_task->schedule();
            sync_is_requested = true;
        }

        std::unique_lock lock(state_mutex);
        state_changed.wait_for(lock, std::chrono::milliseconds(100));
    }
}

bool StorageSimpleReplicatedMergeTree::isPartRemovedFromCommonSet(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info) const
{
    Strings names;
    const String partition_path = getPartitionPath(info.getPartitionId());
    auto code = zookeeper->tryGetChildren(partition_path, names);
    if (code == Coordination::Error::ZNONODE)
        return true;
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, partition_path);

    for (const auto & name : names)
    {
        /// A marker of a removed range tells that the parts inside it are removed.
        auto common_info = MergeTreePartInfo::tryParsePartName(name, format_version);
        if (common_info && !isDropMarker(*common_info) && common_info->contains(info))
            return false;
    }

    return true;
}

void StorageSimpleReplicatedMergeTree::waitForQuorum(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, size_t quorum, UInt64 timeout_ms, ContextPtr query_context)
{
    LOG_DEBUG(log, "Waiting for {} replicas to have the parts {}", quorum, fmt::join(part_names, ", "));

    ProfileEvents::increment(ProfileEvents::QuorumParts, part_names.size());
    ProfileEventTimeIncrement<Microseconds> quorum_wait_elapsed(ProfileEvents::QuorumWaitMicroseconds);

    std::vector<MergeTreePartInfo> infos;
    for (const auto & part_name : part_names)
        infos.push_back(MergeTreePartInfo::fromPartName(part_name, format_version));

    /// The parts are already in the common set of parts: the data is inserted, and the other replicas will get it.
    /// So if the quorum cannot be checked, it is not a failure of the INSERT: its status is unknown.
    auto unknown_status = [&](const String & reason)
    {
        ProfileEvents::increment(ProfileEvents::QuorumFailedInserts);
        return Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "The data is inserted, but it is unknown whether the quorum of {} replicas is reached: {}. The other replicas will get the data later",
            quorum, reason);
    };

    Stopwatch watch;
    while (true)
    {
        if (shutdown_called)
            throw unknown_status("the table is shut down");

        checkCanContinueWaiting(query_context);

        QuorumStatus status = QuorumStatus::NotReached;

        try
        {
            fiu_do_on(FailPoints::simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum,
            {
                throw Coordination::Exception::fromMessage(Coordination::Error::ZCONNECTIONLOSS,
                    "Injected fault: the connection with Keeper is lost while the INSERT is waiting for the quorum");
            });

            status = isQuorumReached(zookeeper, infos, quorum);
        }
        catch (const Coordination::Exception & e)
        {
            throw unknown_status(e.message());
        }

        if (status == QuorumStatus::Reached)
            return;

        /// The removal (`DROP PARTITION`, `DROP PART`, `TRUNCATE`) does not tell whether the parts were on enough replicas,
        /// so the INSERT is not reported as successful.
        if (status == QuorumStatus::PartRemoved)
            throw unknown_status("the inserted parts were removed before the quorum was reached");

        if (watch.elapsedMilliseconds() >= timeout_ms)
        {
            ProfileEvents::increment(ProfileEvents::QuorumFailedInserts);
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "The data is inserted, but the quorum of {} replicas was not reached in {} ms. The other replicas will get the data later",
                quorum, timeout_ms);
        }

        sleepForMilliseconds(50);
    }
}

StorageSimpleReplicatedMergeTree::QuorumStatus StorageSimpleReplicatedMergeTree::isQuorumReached(
    const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & infos, size_t quorum) const
{
    bool satisfied = true;

    /// The replicas that were removed can remain in the entries of the parts.
    const Strings existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

    for (const auto & info : infos)
    {
        /// The part can be merged while we are waiting, then check the part that contains it.
        const String partition_path = getPartitionPath(info.getPartitionId());

        /// The node of a partition is never removed while the table exists, so every error is an exception,
        /// and the query that is waiting for the quorum reports that the status of the insert is unknown.
        /// No error is treated as a reached quorum.
        const Strings names_in_partition = zookeeper->getChildren(partition_path);

        String containing_part;
        for (const auto & name : names_in_partition)
        {
            auto common_info = MergeTreePartInfo::tryParsePartName(name, format_version);
            if (common_info && containsPart(*common_info, info))
            {
                containing_part = name;
                break;
            }
        }

        /// The part was removed.
        if (containing_part.empty())
            return QuorumStatus::PartRemoved;

        String data;
        if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(partition_path, containing_part), data))
        {
            satisfied = false;
            continue;
        }

        auto entry = PartEntry::parse(data);
        if (entry.type == PartEntry::Type::Drop)
            return QuorumStatus::PartRemoved;

        /// If the inserted part was merged or mutated in the meantime, the replicas that had it at that moment are counted as well:
        /// they have the inserted rows even if they do not have the result of the merge yet, and even if they cannot produce it,
        /// because they do not have another source part of the merge.
        /// A replica that obtains the inserted part after the merge was assigned tells about it in the entry of the result,
        /// see `registerReplicaForSourcePart`.
        const Strings replicas_with_data = entry.getReplicasWithDataOfPart(info, format_version);
        size_t num_replicas_with_data = static_cast<size_t>(std::ranges::count_if(replicas_with_data, [&](const String & replica)
        {
            return std::ranges::find(existing_replicas, replica) != existing_replicas.end();
        }));

        if (num_replicas_with_data < quorum)
            satisfied = false;
    }

    return satisfied ? QuorumStatus::Reached : QuorumStatus::NotReached;
}

void StorageSimpleReplicatedMergeTree::attachRestoredParts(
    MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::attachRestoredParts");
    /// The mutation versions of the parts are the block numbers of the table that was backed up,
    /// they have no meaning for this table, so the parts are added as new parts, like the attached ones.
    std::vector<NewPart> new_parts;
    for (auto & part : parts)
        new_parts.push_back(NewPart{.part = part, .block_ids = {}, .reset_mutation = true});

    commitNewParts(new_parts, -1, query_context);
}

PartitionCommandsResultInfo StorageSimpleReplicatedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::attachPartition");
    assertCanWrite();

    PartitionCommandsResultInfo results;
    PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
    /// An attached part gets a mutation version newer than every mutation (`reset_mutation`), so no pending mutation applies to it.
    MutableDataPartsVector loaded_parts = tryLoadPartsToAttach(
        command, query_context, renamed_parts, /* check_simple_aggregate_functions */ true, /* pending_metadata_mutations_apply */ false);

    /// The parts that are attached to several replicas are attached to the table only once:
    /// the hash of the part is used as the identifier of the block for deduplication.
    /// For the same reason, if the query attaches several parts with the same data, only one of them is attached.
    /// A part is skipped as a duplicate only if the data of the part that was attached earlier is not lost, as for an INSERT,
    /// see `ensureDuplicatesAreNotLost`: the query that had attached it could have failed after the part was added to the common set,
    /// and then that part is only in the `detached` directory of its replica. If this replica does not have that part,
    /// the part that is being attached is stored under its name.
    std::vector<NewPart> new_parts;
    std::vector<size_t> indexes;
    NameSet block_ids;
    for (size_t i = 0; i < loaded_parts.size(); ++i)
    {
        String block_id = loaded_parts[i]->info.getPartitionId() + "_" + loaded_parts[i]->checksums.getTotalChecksumHex();
        if (!block_ids.insert(block_id).second)
        {
            LOG_INFO(log, "Part {} is not attached, because a part with the same data is attached by the same query", loaded_parts[i]->name);
            continue;
        }

        /// The version metadata is written on part creation to distinguish the part from the parts that were created by a transaction.
        loaded_parts[i]->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);

        NewPart new_part;
        new_part.part = loaded_parts[i];
        new_part.block_ids.push_back(std::move(block_id));
        new_part.reset_mutation = true;
        new_part.reset_level = true;
        new_parts.push_back(std::move(new_part));
        indexes.push_back(i);
    }

    Strings old_names;
    for (const auto & part : loaded_parts)
        old_names.push_back(part->name);

    auto add_result = [&](const NewPart & new_part, size_t index)
    {
        results.push_back(PartitionCommandResultInfo{
            .command_type = "ATTACH_PART",
            .partition_id = new_part.part->info.getPartitionId(),
            .part_name = new_part.part->name,
            .old_part_name = renamed_parts.old_and_new_names[index].old_dir,
        });

        /// The directory in `detached` does not exist anymore.
        renamed_parts.old_and_new_names[index].old_dir.clear();
        LOG_INFO(log, "Attached part {} as {}", old_names[index], new_part.part->name);
    };

    /// A part that is stored under the name of an existing part is in the table, also if the query fails after that
    /// (while it checks another part): its directory is not in `detached` anymore, and it must not be renamed back.
    SCOPE_EXIT({
        for (size_t i = 0; i < new_parts.size(); ++i)
            if (new_parts[i].is_stored_as_existing_part)
                renamed_parts.old_and_new_names[indexes[i]].old_dir.clear();
    });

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
            else if (new_parts[i].is_stored_as_existing_part)
            {
                /// The same part is attached to the table, but this replica did not have it: the part is in the table
                /// of this replica under the name of that part.
                add_result(new_parts[i], indexes[i]);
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
        add_result(new_parts[i], indexes[i]);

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

bool StorageSimpleReplicatedMergeTree::removeBlocksOfRemovedParts(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & removed_ranges_infos)
{
    /// The identifiers of the blocks are removed, so the same data can be inserted again after it was removed.
    /// An identifier starts with the identifier of the partition, and the value of the node is the name of the part.
    const String blocks_path = zkutil::joinZooKeeperPath(zookeeper_path, "blocks");
    bool all_removed = true;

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

    /// An INSERT of the removed data can be repeated at this moment. It replaces the block of a removed part
    /// or creates the block again if it is already removed, and the new block refers to the new part, see `commitNewParts`.
    /// Such a block must stay. A block is created or replaced only by a transaction that allocates block numbers,
    /// so the blocks are removed by a transaction that checks that no block numbers were allocated since the blocks were read.
    const String block_number_path = zkutil::joinZooKeeperPath(zookeeper_path, "block_number");
    constexpr size_t max_tries = 10;

    for (size_t batch_begin = 0; batch_begin < candidates.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(candidates.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<String> paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(zkutil::joinZooKeeperPath(blocks_path, candidates[i]));

        /// The blocks of the batch that refer to the removed parts are removed, or there are no such blocks.
        bool done = false;
        for (size_t try_no = 0; try_no < max_tries && !done; ++try_no)
        {
            Coordination::Stat block_number_stat;
            zookeeper->get(block_number_path, &block_number_stat);

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(block_number_path, block_number_stat.version));

            auto responses = zookeeper->tryGet(paths);
            for (size_t i = 0; i < paths.size(); ++i)
            {
                if (responses[i].error != Coordination::Error::ZOK)
                    continue;

                auto part_info = MergeTreePartInfo::tryParsePartName(responses[i].data, format_version);
                if (!part_info)
                    continue;

                bool is_removed = std::ranges::any_of(removed_ranges_infos, [&](const MergeTreePartInfo & range) { return containsPart(range, *part_info); });
                if (is_removed)
                    ops.emplace_back(zkutil::makeRemoveRequest(paths[i], -1));
            }

            /// There is nothing to remove.
            if (ops.size() == 1)
            {
                done = true;
                break;
            }

            Coordination::Responses op_responses;
            auto code = zookeeper->tryMulti(ops, op_responses);

            /// Parts were added to the table, or a block was removed by the cleanup of old blocks in the meantime: read the blocks again.
            if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                continue;

            zkutil::KeeperMultiException::check(code, ops, op_responses);
            done = true;
        }

        /// An INSERT of the same data replaces such a block while the markers of the removed ranges exist,
        /// and the markers are not removed until the blocks are removed, see `clearProcessedDropMarkers`.
        if (!done)
        {
            LOG_INFO(log, "Some blocks of the removed parts are not removed, because parts are being added to the table at the same time");
            all_removed = false;
        }
    }

    return all_removed;
}

void StorageSimpleReplicatedMergeTree::dropPartsInPartitions(const std::vector<String> & partition_ids, bool detach, ContextPtr query_context)
{
    assertCanWrite();
    auto zookeeper = getZooKeeper();

    Strings markers;
    std::vector<MergeTreePartInfo> marker_infos;

    /// The markers of the earlier removals in these partitions that are not processed by all replicas yet.
    Strings earlier_markers;
    std::vector<MergeTreePartInfo> earlier_marker_infos;

    PartEntry entry;
    entry.type = PartEntry::Type::Drop;
    entry.create_time = time(nullptr);
    entry.creator = replica_name;
    entry.detach = detach;

    /// The marker of a partition has the block number that is allocated by the transaction, with a placeholder instead of it
    /// in the requests, see `commitWithBlockNumbers`.
    auto get_marker_name_with_placeholder = [&](const String & partition_id, const String & placeholder)
    {
        auto get_marker_name = [&](Int64 block_number)
        {
            return getDropMarkerName(
                MergeTreePartInfo(partition_id, 0, block_number, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER));
        };
        return makeNameWithPlaceholder(get_marker_name(0), get_marker_name(1), placeholder);
    };

    Strings partitions_of_markers;
    String placeholder_of_markers;

    constexpr size_t max_tries = 1000;
    for (size_t try_no = 0;; ++try_no)
    {
        /// The parts of the partitions are replaced with the markers. A block number is allocated for the markers,
        /// so all parts that were inserted before have lesser block numbers and all parts that are inserted later have greater block numbers.
        ///
        /// The transaction checks that no part was added to a partition or removed from it since its parts were listed
        /// (every such change is a change of the children of the node of the partition): a part that is inserted in between
        /// has a lesser block number than the marker, and it would stay in the common set inside the removed range.
        /// A part can also be replaced by a merge or a mutation in the meantime. Then everything is repeated.
        auto make_requests = [&](size_t, const String & placeholder, Coordination::Requests & ops)
        {
            partitions_of_markers.clear();
            placeholder_of_markers = placeholder;
            earlier_markers.clear();
            earlier_marker_infos.clear();

            for (const auto & partition_id : partition_ids)
            {
                Strings names;
                Coordination::Stat partition_stat;
                auto code = zookeeper->tryGetChildren(getPartitionPath(partition_id), names, &partition_stat);
                if (code == Coordination::Error::ZNONODE || names.empty())
                    continue;
                if (code != Coordination::Error::ZOK)
                    throw Coordination::Exception::fromPath(code, getPartitionPath(partition_id));

                /// The markers of the earlier removals stay: a marker is removed only when all replicas have processed it.
                /// A replica that has not done it yet processes the markers in the order of their creation, so it does
                /// what every query has requested (the parts of a `DETACH` query are copied to the `detached` directory
                /// even if the partition is dropped after that), and the queries that wait for these markers continue to wait.
                bool has_parts = false;
                Coordination::Requests remove_ops;
                for (const auto & name : names)
                {
                    auto info = MergeTreePartInfo::fromPartName(name, format_version);
                    if (isDropMarker(info))
                    {
                        earlier_marker_infos.push_back(std::move(info));
                        earlier_markers.push_back(name);
                        continue;
                    }

                    remove_ops.emplace_back(zkutil::makeRemoveRequest(getPartPath(partition_id, name), -1));
                    has_parts = true;
                }

                /// All parts of the partition are already removed by the earlier queries.
                if (!has_parts)
                    continue;

                Coordination::Stat stat_to_check{
                    .czxid = -1,
                    .mzxid = -1,
                    .ctime = -1,
                    .mtime = -1,
                    .version = -1,
                    .cversion = partition_stat.cversion,
                    .aversion = -1,
                    .ephemeralOwner = -1,
                    .dataLength = -1,
                    .numChildren = -1,
                    .pzxid = -1,
                };
                ops.emplace_back(zkutil::makeCheckRequest(
                    getPartitionPath(partition_id), /*version=*/ -1, /*not_exists=*/ false, std::move(stat_to_check)));
                ops.insert(ops.end(), remove_ops.begin(), remove_ops.end());

                /// The marker covers all blocks of the partition that are allocated to this moment.
                ops.emplace_back(zkutil::makeCreateRequest(
                    getPartPath(partition_id, get_marker_name_with_placeholder(partition_id, placeholder)), entry.toString(), zkutil::CreateMode::Persistent));
                partitions_of_markers.push_back(partition_id);
            }
        };

        Int64 block_number = 0;
        size_t failed_request_index = 0;
        auto code = commitWithBlockNumbers(1, make_requests, block_number, failed_request_index);

        if (code == Coordination::Error::ZOK)
        {
            for (const auto & partition_id : partitions_of_markers)
            {
                MergeTreePartInfo marker_info(partition_id, 0, block_number, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
                String marker = getDropMarkerName(marker_info);

                String marker_in_keeper = get_marker_name_with_placeholder(partition_id, placeholder_of_markers);
                boost::replace_all(marker_in_keeper, placeholder_of_markers, toString(block_number));
                if (marker_in_keeper != marker)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The marker {} of a removed range is created with another name: {}", marker, marker_in_keeper);

                marker_infos.push_back(std::move(marker_info));
                markers.push_back(std::move(marker));
            }
            break;
        }

        /// A part was added, replaced or removed concurrently (for example, by an INSERT or by a merge), try again.
        const bool is_changed_concurrently = code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION;
        if (!is_changed_concurrently || try_no >= max_tries)
            throw Coordination::Exception::fromMessage(code, "Cannot remove parts from the common set of parts");
    }

    /// Otherwise there was nothing to remove.
    if (!markers.empty())
    {
        LOG_INFO(log, "Removed all parts in partitions {} from the common set of parts", fmt::join(partition_ids, ", "));

        /// The query can be interrupted at this point, or it can fail to remove the blocks.
        /// Then they are removed by the cleanup before it removes the markers, see `clearProcessedDropMarkers`.
        FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_removing_blocks);
        removeBlocksOfRemovedParts(zookeeper, marker_infos);
    }

    /// The query returns when the replicas do not have the data of the partitions (this replica, and the other replicas
    /// if it is requested by `alter_sync`), so the earlier removals in these partitions have to be processed as well:
    /// the parts that were removed by another query can be still on the replicas.
    marker_infos.insert(marker_infos.end(), earlier_marker_infos.begin(), earlier_marker_infos.end());
    markers.insert(markers.end(), earlier_markers.begin(), earlier_markers.end());

    if (markers.empty())
        return;

    /// Remove the parts from this replica.
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        for (const auto & info : marker_infos)
            changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
    }
    syncWithKeeper(zookeeper);

    const UInt64 alter_sync = query_context->getSettingsRef()[Setting::alter_sync];
    if (alter_sync >= 2)
        waitForDropMarkersOnReplicas(zookeeper, marker_infos, markers, /*only_active=*/ alter_sync == 3, query_context);
}

void StorageSimpleReplicatedMergeTree::waitForDropMarkersOnReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const std::vector<MergeTreePartInfo> & marker_infos, const Strings & markers,
    bool only_active, ContextPtr query_context)
{
    const Int64 inactive_timeout_seconds = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    Stopwatch watch;

    /// The query waits for the replicas that exist when the markers are added: a replica that is created later
    /// does not have the removed parts anyway, and waiting for it could make the query fail.
    /// It is also true for a replica that is dropped and created again with the same name, see `getReplicasToWait`.
    const ReplicasToWait replicas_to_wait = getReplicasToWait(zookeeper, query_context);

    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// A replica that is removed in the meantime is not waited for, it is checked after reading the state of the replicas.
        Strings replicas;
        for (const auto & [replica, _] : replicas_to_wait)
            replicas.push_back(replica);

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

        NameSet active_unfinished_replicas;
        for (const auto & replica : unfinished_replicas)
            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
                active_unfinished_replicas.insert(replica);

        /// The state that was read can belong to a replica that is removed, or dropped and created again with the same name, in the meantime.
        const NameSet remaining_replicas = getRemainingReplicasToWait(zookeeper, replicas_to_wait);
        std::erase_if(unfinished_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
        if (unfinished_replicas.empty())
            return;

        bool has_active_unfinished_replica = false;
        for (const auto & replica : unfinished_replicas)
            if (active_unfinished_replicas.contains(replica))
                has_active_unfinished_replica = true;

        /// The inactive replicas will remove the data when they become active.
        if (!has_active_unfinished_replica && only_active)
            return;

        if (!has_active_unfinished_replica && inactive_timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(inactive_timeout_seconds))
            throw Exception(ErrorCodes::UNFINISHED,
                "The data is removed, but some replicas are inactive right now: {}. They will remove the data when they become active",
                fmt::join(unfinished_replicas, ", "));

        sleepForMilliseconds(100);
    }
}

void StorageSimpleReplicatedMergeTree::dropPartImpl(const String & part_name, bool detach, bool throw_if_noop, ContextPtr query_context)
{
    assertCanWrite();
    auto zookeeper = getZooKeeper();

    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const String part_path = getPartPath(info, part_name);

    /// The marker covers exactly the blocks of the part.
    MergeTreePartInfo marker_info(info.getPartitionId(), info.min_block, info.max_block, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
    const String marker = getDropMarkerName(marker_info);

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

    /// The same as in `dropPartsInPartitions`: if the blocks are not removed here, the cleanup removes them before the marker.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_removing_blocks);
    removeBlocksOfRemovedParts(zookeeper, {marker_info});

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
    }
    syncWithKeeper(zookeeper);

    const UInt64 alter_sync = query_context->getSettingsRef()[Setting::alter_sync];
    if (alter_sync >= 2)
        waitForDropMarkersOnReplicas(zookeeper, {marker_info}, {marker}, /*only_active=*/ alter_sync == 3, query_context);
}

void StorageSimpleReplicatedMergeTree::processDropMarkers(const zkutil::ZooKeeperPtr & zookeeper, const Strings & markers)
{
    /// At this moment the parts of the ranges are removed from the common set of parts, and the replica still has them.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_processing_removed_ranges);

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    /// The markers are processed in the order of their creation: if a part was dropped and then its partition was detached,
    /// the part must not be copied to the `detached` directory, and if a partition was detached and then dropped, its parts must be copied.
    /// A marker that intersects with an earlier marker has a greater maximum block number: the marker of a partition is created
    /// with a new block number, and the marker of a part covers the blocks of a part that is in the common set at that moment,
    /// so it intersects with an earlier marker only if the part is a result of a merge of the parts around a removed part.
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> sorted_markers;
    sorted_markers.reserve(markers.size());
    for (const auto & marker : markers)
        sorted_markers.emplace_back(MergeTreePartInfo::fromPartName(marker, format_version), marker);
    std::ranges::stable_sort(sorted_markers, {}, [](const auto & elem) { return elem.first.max_block; });

    for (const auto & [marker_info, marker] : sorted_markers)
    {
        String data;
        if (!zookeeper->tryGet(getPartPath(marker_info, marker), data))
            continue;

        auto entry = PartEntry::parse(data);

        auto get_parts_inside_range = [&]
        {
            DataPartsVector res;
            for (const auto & part : getDataPartsVectorInPartitionForInternalUsage(DataPartState::Active, marker_info.getPartitionId()))
                if (containsPart(marker_info, part->info))
                    res.push_back(part);
            return res;
        };

        DataPartsVector parts_to_detach;
        {
            std::lock_guard lock(state_mutex);

            /// If the replica is already registered in the marker, it has processed the marker before it was restarted,
            /// and the parts are already copied. They are in the working set again, because they were not deleted from disk yet.
            /// A replica on read-only disks does not copy the parts: the replica that writes to the same storage does it.
            const bool copy_to_detached = entry.detach && !entry.hasReplica(replica_name) && !isStaticStorage();

            /// After that, no part inside the range can be added to the working set:
            /// new parts are added to the working set only while `state_mutex` is locked, and the range is checked.
            /// An `INSERT` that has committed its part to Keeper before the marker was created, and that makes the part visible
            /// only now, copies the part to `detached` itself if the range is detached, see `commitNewParts`.
            addRemovedRange(marker_info, copy_to_detached);

            if (copy_to_detached)
                parts_to_detach = get_parts_inside_range();
        }

        /// The parts are copied without the mutex: it can take a long time, and the queries lock the mutex.
        for (const auto & part : parts_to_detach)
        {
            String part_dir = part->getDataPartStorage().getPartDirectory();
            LOG_INFO(log, "Detaching {}", part_dir);
            auto holder = getTemporaryPartDirectoryHolder(String(DETACHED_DIR_NAME) + "/" + part_dir);
            part->makeCloneInDetached("", metadata_snapshot, /*disk_transaction=*/ {});
        }

        DataPartsVector parts_to_remove;
        {
            std::lock_guard lock(state_mutex);

            /// No parts were added inside the range in the meantime, so all these parts are copied if it was needed.
            parts_to_remove = get_parts_inside_range();
            removePartsFromWorkingSet(NO_TRANSACTION_RAW, parts_to_remove, /*clear_without_timeout=*/ true);

            for (auto it = missing_parts.begin(); it != missing_parts.end();)
            {
                if (!it->second.is_processing && containsPart(marker_info, it->second.info))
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
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::dropPartsNoWaitNoThrow");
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
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::dropPart");
    dropPartImpl(part_name, detach, /*throw_if_noop=*/ true, query_context);
}

void StorageSimpleReplicatedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::dropPartition");
    assertCanWrite();

    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
    {
        auto zookeeper = getZooKeeper();
        dropPartsInPartitions(zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "parts")), detach, query_context);
    }
    else
    {
        dropPartsInPartitions({getPartitionIDFromQuery(partition, query_context)}, detach, query_context);
    }
}

void StorageSimpleReplicatedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::truncate");
    assertCanWrite();
    auto zookeeper = getZooKeeper();
    dropPartsInPartitions(zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "parts")), /*detach=*/ false, query_context);
}

}
