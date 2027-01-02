#include <Storages/StorageSimpleReplicatedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabasesCommon.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/extractKeyExpressionList.h>
#include <Common/FailPoint.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <limits>
#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsBool allow_nondeterministic_mutations;
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsUInt64 mutations_sync;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool always_fetch_mutated_part;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace FailPoints
{
    extern const char simple_replicated_merge_tree_postpone_applying_metadata[];
    extern const char simple_replicated_merge_tree_pause_before_mutations_snapshot[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int NO_ZOOKEEPER;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNFINISHED;
    extern const int UNKNOWN_FORMAT_VERSION;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The entry of a mutation
/// ---------------------------------------------------------------------------------------------------------------------

String StorageSimpleReplicatedMergeTree::MutationEntry::znodeName(Int64 version)
{
    /// The version is a block number that is allocated by the transaction that creates the node, and Keeper puts it into the name
    /// as it is, see `commitWithBlockNumbers`. So the name is not padded with zeros.
    return DB::toString(version);
}

String StorageSimpleReplicatedMergeTree::MutationEntry::toString() const
{
    WriteBufferFromOwnString out;
    out << "format version: 1\n"
        << "create time: " << static_cast<UInt64>(create_time) << "\n"
        << "source replica: " << escape << source_replica << "\n"
        << "alter version: " << alter_version << "\n";

    if (alter_version != -1)
    {
        out << "previous metadata: " << escape << previous_metadata << "\n"
            << "previous columns: " << escape << previous_columns << "\n";
    }

    out << "commands: ";
    commands->writeText(out, /*with_pure_metadata_commands=*/ false);
    out << "\n";
    return out.str();
}

StorageSimpleReplicatedMergeTree::MutationEntry StorageSimpleReplicatedMergeTree::MutationEntry::parse(const String & str, Int64 version)
{
    MutationEntry res;
    res.version = version;

    ReadBufferFromString in(str);

    UInt64 format_version = 0;
    in >> "format version: " >> format_version >> "\n";
    if (format_version != 1)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of a mutation of a SimpleReplicatedMergeTree table", format_version);

    UInt64 create_time = 0;
    in >> "create time: " >> create_time >> "\n";
    res.create_time = static_cast<time_t>(create_time);

    in >> "source replica: " >> escape >> res.source_replica >> "\n";
    in >> "alter version: " >> res.alter_version >> "\n";

    if (res.alter_version != -1)
    {
        in >> "previous metadata: " >> escape >> res.previous_metadata >> "\n";
        in >> "previous columns: " >> escape >> res.previous_columns >> "\n";
    }

    in >> "commands: ";
    auto commands = std::make_shared<MutationCommands>();
    commands->readText(in, /*with_pure_metadata_commands=*/ false);
    in >> "\n";
    assertEOF(in);

    res.commands = std::move(commands);
    return res;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Synchronization of mutations with Keeper
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::syncMutationsWithKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    const String mutations_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");

    Coordination::WatchCallbackPtr watch;
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        watch = changes_in_keeper->mutations_watch;
    }

    Coordination::Stat stat;
    Strings names = zookeeper->getChildrenWatch(mutations_path, &stat, watch);

    std::set<Int64> versions_in_keeper;
    for (const auto & name : names)
        versions_in_keeper.insert(parse<Int64>(name));

    std::vector<Int64> new_versions;
    {
        std::lock_guard lock(state_mutex);
        for (Int64 version : versions_in_keeper)
            if (!mutations.contains(version))
                new_versions.push_back(version);
    }

    std::vector<MutationEntry> new_entries;
    if (!new_versions.empty())
    {
        std::vector<String> paths;
        for (Int64 version : new_versions)
            paths.push_back(zkutil::joinZooKeeperPath(mutations_path, MutationEntry::znodeName(version)));

        auto responses = zookeeper->tryGet(paths);
        for (size_t i = 0; i < new_versions.size(); ++i)
        {
            /// The mutation could be removed in the meantime.
            if (responses[i].error == Coordination::Error::ZNONODE)
            {
                versions_in_keeper.erase(new_versions[i]);
                continue;
            }

            if (responses[i].error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(responses[i].error, paths[i]);

            auto entry = MutationEntry::parse(responses[i].data, new_versions[i]);

            /// The partitions of the commands with `IN PARTITION` were resolved when the mutation was created.
            auto commands = std::make_shared<MutationCommands>(*entry.commands);
            resolvePartitionIdsOfScopedCommands(*commands, getContext(), /*only_pinned=*/ true);
            entry.commands = std::move(commands);

            new_entries.push_back(std::move(entry));
        }
    }

    std::vector<Int64> killed_versions;

    {
        std::lock_guard lock(state_mutex);

        for (auto it = mutations.begin(); it != mutations.end();)
        {
            if (versions_in_keeper.contains(it->first))
            {
                ++it;
                continue;
            }

            if (!it->second.is_done)
            {
                /// The mutation was removed before it was done: it was killed.
                decrementMutationsCounters(mutation_counters, *it->second.commands);
                killed_mutations.insert(it->first);
                killed_versions.push_back(it->first);
                LOG_INFO(log, "The mutation {} was removed before it was done", MutationEntry::znodeName(it->first));
            }
            else
            {
                /// The mutation is done on all replicas, but a query can still have the parts from before it, see `removed_mutations`.
                removed_mutations.emplace(it->first, std::move(it->second));
            }

            it = mutations.erase(it);
        }

        if (!killed_versions.empty())
        {
            /// Several mutations are applied to a part by one task, so a failure that is recorded for another mutation
            /// could be caused by the commands of the killed mutation. Forget the failures and try to produce the parts right away.
            for (auto & [version, mutation] : mutations)
            {
                mutation.latest_failed_part.clear();
                mutation.latest_fail_time = 0;
                mutation.latest_fail_reason.clear();
                mutation.latest_fail_error_code_name.clear();
            }

            for (auto & [part_name, missing_part] : missing_parts)
            {
                if (missing_part.info.getDataVersion() >= killed_versions.front())
                {
                    missing_part.num_tries = 0;
                    missing_part.postpone_until_ms = 0;
                    missing_part.last_exception.clear();
                    missing_part.is_postponed = false;
                }
            }
        }

        for (auto & entry : new_entries)
        {
            Int64 version = entry.version;
            if (mutations.contains(version))
                continue;

            LOG_INFO(log, "Loaded the mutation {}: {}", MutationEntry::znodeName(version), entry.commands->toString(false));
            incrementMutationsCounters(mutation_counters, *entry.commands);
            mutations.emplace(version, std::move(entry));

            /// The query that is creating the mutation will know that the mutation existed, see `loadCreatedMutation`.
            if (mutations_being_created > 0)
                mutations_loaded_while_being_created.insert(version);
        }

        mutations_node_version = stat.version;
        state_changed.notify_all();
    }

    if (!killed_versions.empty())
    {
        /// Cancel the tasks that apply the killed mutations to parts on this replica. The parts will be produced without these mutations.
        for (Int64 version : killed_versions)
            getContext()->getMergeList().cancelPartMutations(getStorageID(), {}, version);

        background_operations_assignee.trigger();
    }
}

void StorageSimpleReplicatedMergeTree::updateMutationsState(const zkutil::ZooKeeperPtr & zookeeper)
{
    Int64 pointer = -1;
    bool need_update_pointer = false;

    {
        std::lock_guard lock(state_mutex);

        forgetRemovedMutations();

        if (mutations.empty())
            return;

        /// A mutation is done on the replica when the data versions of all its parts and of all parts that it has to obtain
        /// are not less than the version of the mutation (the data version of a mutated part is the version of the mutation),
        /// and the replica has the rows that were in the table when the mutation was created.
        Int64 min_data_version = std::numeric_limits<Int64>::max();

        for (const auto & part : getDataPartsVectorForInternalUsage())
            min_data_version = std::min(min_data_version, part->info.getDataVersion());

        for (const auto & [partition_id, parts] : common_parts)
            for (const auto & [info, name] : parts)
                if (!isDropMarker(info))
                    min_data_version = std::min(min_data_version, info.getDataVersion());

        /// The version of a mutation is a block number: a part with a smaller block number has the rows that are older than the mutation.
        /// If the replica has neither such a part nor its source parts (the part was mutated by another replica and is not fetched yet),
        /// a query on this replica would not see the mutated rows, so the mutation is not done here.
        Int64 min_block_of_missing_rows = std::numeric_limits<Int64>::max();
        for (const auto & [part_name, missing_part] : missing_parts)
            if (!missing_part.has_source_parts)
                min_block_of_missing_rows = std::min(min_block_of_missing_rows, missing_part.info.min_block);

        bool changed = false;
        for (auto & [version, mutation] : mutations)
        {
            if (version > min_data_version || version > min_block_of_missing_rows || !mutation.parts_are_synced)
                break;

            if (!mutation.is_done)
            {
                mutation.is_done = true;
                mutation.finish_time = time(nullptr);
                decrementMutationsCounters(mutation_counters, *mutation.commands);
                changed = true;
                LOG_INFO(log, "The mutation {} is done on this replica", MutationEntry::znodeName(version));
            }

            pointer = version;
        }

        need_update_pointer = pointer > mutation_pointer_in_keeper;

        if (changed)
            state_changed.notify_all();
    }

    if (need_update_pointer)
    {
        zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "mutation_pointer"), toString(pointer));

        std::lock_guard lock(state_mutex);
        mutation_pointer_in_keeper = std::max(mutation_pointer_in_keeper, pointer);
    }
}

MutationCommandsConstPtr StorageSimpleReplicatedMergeTree::getMutationCommands(
    Int64 from_version, Int64 to_version, Int32 required_mutations_version, Strings & mutation_ids, Int64 & max_alter_version) const
{
    auto commands = std::make_shared<MutationCommands>();
    max_alter_version = -1;

    std::lock_guard lock(state_mutex);

    if (mutations_node_version < required_mutations_version)
        throw Exception(ErrorCodes::ABORTED,
            "The mutations are not loaded from Keeper yet: the version {} of the list of mutations is required, the loaded version is {}",
            required_mutations_version, mutations_node_version);

    for (auto it = mutations.upper_bound(from_version); it != mutations.end() && it->first <= to_version; ++it)
    {
        const auto & mutation = it->second;
        mutation_ids.push_back(MutationEntry::znodeName(it->first));
        commands->insert(commands->end(), mutation.commands->begin(), mutation.commands->end());
        max_alter_version = std::max(max_alter_version, mutation.alter_version);
    }

    if (!mutations.contains(to_version))
        LOG_INFO(log, "There is no mutation with version {}, it was killed", to_version);

    return commands;
}

void StorageSimpleReplicatedMergeTree::updateMutationEntriesErrors(
    const String & part_name, Int64 from_version, Int64 to_version, const Strings & applied_mutation_ids,
    bool is_successful, const String & exception_message, const String & error_code_name)
{
    std::lock_guard lock(state_mutex);

    if (!is_successful)
    {
        /// If one of the mutations was removed (killed) while the task was applying it,
        /// the failure could be caused by its commands, and it tells nothing about the remaining mutations.
        for (const auto & mutation_id : applied_mutation_ids)
            if (!mutations.contains(parse<Int64>(mutation_id)))
                return;
    }

    for (auto it = mutations.upper_bound(from_version); it != mutations.end() && it->first <= to_version; ++it)
    {
        auto & mutation = it->second;
        if (is_successful)
        {
            if (mutation.latest_failed_part == part_name)
            {
                mutation.latest_failed_part.clear();
                mutation.latest_fail_time = 0;
                mutation.latest_fail_reason.clear();
                mutation.latest_fail_error_code_name.clear();
            }
        }
        else
        {
            mutation.latest_failed_part = part_name;
            mutation.latest_fail_time = time(nullptr);
            mutation.latest_fail_reason = exception_message;
            mutation.latest_fail_error_code_name = error_code_name;
        }
    }

    state_changed.notify_all();
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Mutations
/// ---------------------------------------------------------------------------------------------------------------------

std::expected<void, PreformattedMessage> StorageSimpleReplicatedMergeTree::supportsLightweightUpdate() const
{
    return std::unexpected(PreformattedMessage::create("Lightweight updates are not supported for tables with {} engine yet", getName()));
}

void StorageSimpleReplicatedMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::mutate");
    assertCanWrite();
    stopDelayingMergesAfterStartup();
    delayMutationOrThrowIfNeeded(nullptr, query_context);

    const auto & query_settings = query_context->getSettingsRef();

    /// See `waitForMutation`. The mutation is not created, so the query can be repeated without the wait.
    if (query_settings[Setting::mutations_sync] > 0 && (*getSettings())[MergeTreeSetting::always_fetch_mutated_part])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "A synchronous mutation (mutations_sync = {}) is not supported on a replica with the `always_fetch_mutated_part` setting: "
            "such a replica does not apply mutations, and it does not know about the failures of a mutation on the replicas that apply it, "
            "so the query would wait forever if the mutation fails. Use mutations_sync = 0, or run the query on a replica that applies mutations",
            query_settings[Setting::mutations_sync].value);

    Int64 version = 0;
    {
        /// The order of mutations and ALTER queries of metadata is important, because they can depend on each other.
        auto alter_lock = tryLockForAlter(query_settings[Setting::lock_acquire_timeout]);
        if (!alter_lock)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Cannot start mutation in {}ms because some metadata-changing ALTER (MODIFY|RENAME|ADD|DROP) is currently executing. "
                "You can change this timeout with `lock_acquire_timeout` setting",
                query_settings[Setting::lock_acquire_timeout].totalMilliseconds());

        MutationCommands commands_with_partitions = commands;
        /// The partitions of the commands with `IN PARTITION` are resolved once, when the mutation is created,
        /// so all replicas apply the commands to the same partitions.
        resolvePartitionIdsOfScopedCommands(commands_with_partitions, query_context);

        version = createMutation(commands_with_partitions);
    }

    if (query_settings[Setting::mutations_sync] > 0)
        waitForMutation(version, query_settings[Setting::mutations_sync], query_context);
}

Int64 StorageSimpleReplicatedMergeTree::createMutation(const MutationCommands & commands)
{
    const String mutations_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");

    MutationEntry entry;
    entry.create_time = time(nullptr);
    entry.source_replica = replica_name;
    entry.commands = std::make_shared<MutationCommands>(commands);

    Int64 version = 0;
    size_t failed_request_index = 0;
    MutationBeingCreated mutation_being_created(*this);

    auto code = commitWithBlockNumbers(
        1,
        [&](size_t, const String & placeholder, Coordination::Requests & ops)
        {
            /// The version of the node is changed, so the replicas that assign merges will know that their sets of mutations are obsolete.
            ops.emplace_back(zkutil::makeSetRequest(mutations_path, "", -1));
            /// The version of the mutation is the block number, see `MutationEntry::znodeName`.
            ops.emplace_back(zkutil::makeCreateRequest(
                zkutil::joinZooKeeperPath(mutations_path, placeholder), entry.toString(), zkutil::CreateMode::Persistent));
        },
        version,
        failed_request_index);

    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromMessage(code, "Cannot create a mutation");

    LOG_INFO(log, "Created the mutation {}: {}", MutationEntry::znodeName(version), commands.toString(false));

    /// The session can be lost after the transaction: the error is reported by `loadCreatedMutation`.
    loadCreatedMutation(tryGetZooKeeper(), version);
    return version;
}

StorageSimpleReplicatedMergeTree::MutationBeingCreated::MutationBeingCreated(StorageSimpleReplicatedMergeTree & storage_)
    : storage(storage_)
{
    std::lock_guard lock(storage.state_mutex);
    ++storage.mutations_being_created;
}

StorageSimpleReplicatedMergeTree::MutationBeingCreated::~MutationBeingCreated()
{
    std::lock_guard lock(storage.state_mutex);
    --storage.mutations_being_created;
    if (!storage.mutations_being_created)
        storage.mutations_loaded_while_being_created.clear();
}

void StorageSimpleReplicatedMergeTree::loadCreatedMutation(const zkutil::ZooKeeperPtr & zookeeper, Int64 version)
{
    /// The mutation is not added to the mutations in memory directly. They are changed only by the lists of mutations from Keeper,
    /// which are applied one after another. Otherwise a list that was requested before the mutation was created could be applied
    /// after the mutation is added, and the mutation would look like it was removed (killed).
    try
    {
        if (!zookeeper)
            throw Exception(ErrorCodes::NO_ZOOKEEPER, "Cannot get ZooKeeper");
        std::lock_guard sync_lock(sync_mutex);
        syncMutationsWithKeeper(zookeeper);
    }
    catch (Exception & e)
    {
        /// The mutation is already committed to Keeper, and the replicas will apply it. A mutation has no deduplication,
        /// so the error must not look like the query has failed: if it is run again, the mutation is applied twice.
        e.addMessage("The mutation {} is created in Keeper and it will be applied, do not run the query again, "
            "see the `system.mutations` table", MutationEntry::znodeName(version));
        throw;
    }

    {
        std::lock_guard lock(state_mutex);

        if (!mutations.contains(version))
        {
            /// If the mutation was never loaded, it was killed right after it was created. Otherwise it was loaded
            /// by the synchronization before the query has got here, and it was removed after that:
            /// either it was killed, and it is already recorded, or it was done on all replicas and removed by the cleanup.
            const bool was_loaded = mutations_loaded_while_being_created.contains(version);
            if (!was_loaded)
                killed_mutations.insert(version);
        }
    }

    /// The parts have to be listed again, see `MutationEntry::parts_are_synced`.
    sync_task->schedule();
    background_operations_assignee.trigger();
}

bool StorageSimpleReplicatedMergeTree::isMutationDoneOnReplica(Int64 version) const
{
    auto it = mutations.find(version);
    if (it != mutations.end())
        return it->second.is_done;

    /// The mutation was removed: either it was done on all replicas, or it was killed.
    return !killed_mutations.contains(version);
}

void StorageSimpleReplicatedMergeTree::waitForMutation(Int64 version, size_t mutations_sync, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::waitForMutation");
    const String mutation_id = MutationEntry::znodeName(version);

    /// The failures of a mutation are known only from the replica's own attempts to apply it. A replica that always fetches
    /// the mutated parts does not apply mutations, so it would wait forever for a mutation that fails on the other replicas.
    if ((*getSettings())[MergeTreeSetting::always_fetch_mutated_part])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot wait for the mutation {} on a replica with the `always_fetch_mutated_part` setting: such a replica does not apply mutations, "
            "and it does not know about the failures of a mutation on the replicas that apply it, so the query would wait forever "
            "if the mutation fails. The mutation is created and it will be applied asynchronously, see the `system.mutations` table. "
            "Use mutations_sync = 0 (alter_sync = 0 for ALTER queries), or run the query on a replica that applies mutations",
            mutation_id);

    LOG_INFO(log, "Waiting for the mutation {}", mutation_id);

    /// The replicas to wait for are the replicas that exist when the query starts waiting: a replica that is created later
    /// is not required, so that a concurrent scale-out does not delay the query (the same as in `ReplicatedMergeTree`).
    /// It is also true for a replica that is dropped and created again with the same name, see `getReplicasToWait`.
    ReplicasToWait replicas_to_wait;
    if (mutations_sync >= 2)
        replicas_to_wait = getReplicasToWait(getZooKeeper(), query_context);

    /// Load the current list of mutations: an earlier mutation that has failed on this replica
    /// could have been killed on another replica, and then its failure must not be reported.
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->mutations = true;
    }
    syncWithKeeper(getZooKeeper());

    {
        std::unique_lock lock(state_mutex);
        while (true)
        {
            checkCanContinueWaiting(query_context);

            if (killed_mutations.contains(version))
                throw Exception(ErrorCodes::UNFINISHED, "Mutation {} was killed", mutation_id);

            if (isMutationDoneOnReplica(version))
                break;

            /// The mutations are applied in the order of their versions, so the mutation cannot be done while an earlier mutation fails.
            for (auto it = mutations.begin(); it != mutations.end() && it->first <= version; ++it)
            {
                const auto & mutation = it->second;

                /// If the part is not active anymore, it was replaced by a part that was obtained in another way, e.g. it was fetched.
                if (!mutation.is_done && !mutation.latest_fail_reason.empty() && !mutation.latest_failed_part.empty()
                    && getPartIfExists(mutation.latest_failed_part, {DataPartState::Active}))
                    throw Exception(ErrorCodes::UNFINISHED,
                        "Exception happened during execution of mutation '{}' with part '{}' reason: '{}'. "
                        "This error maybe retryable or not. In case of unretryable error, mutation can be killed with KILL MUTATION query",
                        MutationEntry::znodeName(it->first), mutation.latest_failed_part, mutation.latest_fail_reason);
            }

            state_changed.wait_for(lock, std::chrono::milliseconds(200));
        }
    }

    if (mutations_sync < 2)
        return;

    /// Wait for other replicas: for all of them, or only for the active ones.
    const bool only_active = mutations_sync == 3;
    auto zookeeper = getZooKeeper();
    const Int64 inactive_timeout_seconds = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    Stopwatch watch;

    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// The existence of the mutation is checked before the pointers of the replicas: a mutation is removed
        /// by the cleanup only after it is done on all replicas, and the pointers do not decrease.
        const bool mutation_exists = zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "mutations", mutation_id));

        if (!mutation_exists)
        {
            std::lock_guard lock(state_mutex);
            if (killed_mutations.contains(version))
                throw Exception(ErrorCodes::UNFINISHED, "Mutation {} was killed", mutation_id);
        }

        Strings unfinished_replicas;
        Strings unfinished_inactive_replicas;
        for (const auto & [replica, _] : replicas_to_wait)
        {
            /// A replica that is dropped meanwhile is not waited for.
            String pointer_str;
            if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "mutation_pointer"), pointer_str))
                continue;

            Int64 pointer = pointer_str.empty() ? -1 : parse<Int64>(pointer_str);
            if (pointer >= version)
                continue;

            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
                unfinished_replicas.push_back(replica);
            else
                unfinished_inactive_replicas.push_back(replica);
        }

        /// The state that was read can belong to a replica that is dropped and created again with the same name in the meantime.
        if (!unfinished_replicas.empty() || !unfinished_inactive_replicas.empty())
        {
            const NameSet remaining_replicas = getRemainingReplicasToWait(zookeeper, replicas_to_wait);
            std::erase_if(unfinished_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
            std::erase_if(unfinished_inactive_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
        }

        if (unfinished_replicas.empty() && unfinished_inactive_replicas.empty())
            return;

        /// The mutation was removed while it is not done on some replicas: it was killed. This replica does not know about it
        /// from its own state if it has finished the mutation before that, see `syncMutationsWithKeeper`.
        if (!mutation_exists)
        {
            Strings replicas_without_mutation = unfinished_replicas;
            replicas_without_mutation.insert(replicas_without_mutation.end(), unfinished_inactive_replicas.begin(), unfinished_inactive_replicas.end());
            throw Exception(ErrorCodes::UNFINISHED,
                "Mutation {} was killed before it was done on replicas: {}", mutation_id, fmt::join(replicas_without_mutation, ", "));
        }

        /// The inactive replicas apply the mutation when they become active.
        if (unfinished_replicas.empty() && only_active)
            return;

        if (unfinished_replicas.empty() && inactive_timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(inactive_timeout_seconds))
            throw Exception(ErrorCodes::UNFINISHED,
                "Mutation {} is not finished because some replicas are inactive right now: {}. Mutation will be done asynchronously",
                mutation_id, fmt::join(unfinished_inactive_replicas, ", "));

        sleepForMilliseconds(200);
    }
}

void StorageSimpleReplicatedMergeTree::waitForMutation(const String & mutation_id, bool /*wait_for_another_mutation*/)
{
    waitForMutation(parse<Int64>(mutation_id), 1, getContext());
}

std::vector<MergeTreeMutationStatus> StorageSimpleReplicatedMergeTree::getMutationsStatus() const
{
    std::lock_guard lock(state_mutex);

    /// The parts that the mutations have to be applied to: the parts of the replica and the parts that it has to obtain.
    std::vector<std::pair<Int64, String>> part_versions;
    for (const auto & part : getDataPartsVectorForInternalUsage())
        part_versions.emplace_back(part->info.getDataVersion(), part->name);
    std::sort(part_versions.begin(), part_versions.end());

    std::vector<MergeTreeMutationStatus> result;
    for (const auto & [version, mutation] : mutations)
    {
        Names parts_to_do_names;
        for (const auto & [data_version, name] : part_versions)
        {
            if (data_version >= version)
                break;
            parts_to_do_names.push_back(name);
        }

        Names parts_in_progress_names;
        for (const auto & [name, missing_part] : missing_parts)
            if (missing_part.is_processing && missing_part.info.mutation >= version)
                parts_in_progress_names.push_back(name);

        for (const auto & command : *mutation.commands)
        {
            MergeTreeMutationStatus status;
            status.id = MutationEntry::znodeName(version);
            status.command = command.ast_text;
            status.create_time = mutation.create_time;
            status.finish_time = mutation.finish_time;
            status.block_numbers = {{"", version}};
            status.parts_in_progress_names = parts_in_progress_names;
            status.parts_to_do_names = parts_to_do_names;
            status.is_done = mutation.is_done;
            status.latest_failed_part = mutation.latest_failed_part;
            status.latest_fail_time = mutation.latest_fail_time;
            status.latest_fail_reason = mutation.latest_fail_reason;
            status.latest_fail_error_code_name = mutation.latest_fail_error_code_name;
            result.push_back(std::move(status));
        }
    }

    return result;
}

CancellationCode StorageSimpleReplicatedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::killMutation");
    assertCanWrite();
    auto zookeeper = getZooKeeper();

    const String mutations_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");

    LOG_INFO(log, "Killing the mutation {}", mutation_id);

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(mutations_path, mutation_id), -1));
    ops.emplace_back(zkutil::makeSetRequest(mutations_path, "", -1));

    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNONODE)
        return CancellationCode::NotFound;

    zkutil::KeeperMultiException::check(code, ops, responses);

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->mutations = true;
    }
    /// The replica sees that the mutation is removed and cancels the tasks that apply it to parts. Other replicas will do the same.
    syncWithKeeper(zookeeper);

    return CancellationCode::CancelSent;
}

std::map<std::string, MutationCommands> StorageSimpleReplicatedMergeTree::getUnfinishedMutationCommands() const
{
    std::lock_guard lock(state_mutex);

    std::map<std::string, MutationCommands> result;
    for (const auto & [version, mutation] : mutations)
        if (!mutation.is_done)
            result.emplace(MutationEntry::znodeName(version), *mutation.commands);
    return result;
}

MutationCounters StorageSimpleReplicatedMergeTree::getMutationCounters() const
{
    std::lock_guard lock(state_mutex);
    return mutation_counters;
}

void StorageSimpleReplicatedMergeTree::forgetRemovedMutations()
{
    if (removed_mutations.empty())
        return;

    /// A query has the parts that it has taken from the working set. A part that is replaced after that remains in the table
    /// while somebody uses it, see `grabOldParts`. So the commands can be needed only for the parts that the table has, in any state.
    Int64 min_data_version = std::numeric_limits<Int64>::max();
    {
        /// The parts are not copied: a part that is used by somebody else is not removed, and it must not be delayed by this check.
        auto parts_lock = readLockParts();
        for (const auto & part : data_parts_by_info)
            min_data_version = std::min(min_data_version, part->info.getDataVersion());
    }

    /// A removed mutation is only for the parts from before it, see `MutationsSnapshot::getOnFlyMutationCommandsForPart`.
    removed_mutations.erase(removed_mutations.begin(), removed_mutations.upper_bound(min_data_version));
}

void StorageSimpleReplicatedMergeTree::clearOldMutationsInKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    const size_t finished_mutations_to_keep = (*getSettings())[MergeTreeSetting::finished_mutations_to_keep];

    Strings mutation_ids = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"));
    if (mutation_ids.size() <= finished_mutations_to_keep)
        return;

    /// A mutation can be removed when it is done on all replicas.
    Int64 min_pointer = std::numeric_limits<Int64>::max();
    for (const auto & replica : zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas")))
    {
        String pointer_str;
        if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "mutation_pointer"), pointer_str))
            continue;

        min_pointer = std::min(min_pointer, pointer_str.empty() ? -1 : parse<Int64>(pointer_str));
    }

    std::vector<Int64> finished_versions;
    for (const auto & mutation_id : mutation_ids)
    {
        Int64 version = parse<Int64>(mutation_id);
        if (version <= min_pointer)
            finished_versions.push_back(version);
    }

    if (finished_versions.size() <= finished_mutations_to_keep)
        return;

    std::sort(finished_versions.begin(), finished_versions.end());
    finished_versions.resize(finished_versions.size() - finished_mutations_to_keep);

    for (Int64 version : finished_versions)
    {
        LOG_DEBUG(log, "Removing the mutation {}, because it is done on all replicas", MutationEntry::znodeName(version));
        zookeeper->tryRemove(zkutil::joinZooKeeperPath(zookeeper_path, "mutations", MutationEntry::znodeName(version)));
    }
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The mutations that are applied on the fly
/// ---------------------------------------------------------------------------------------------------------------------

StorageSimpleReplicatedMergeTree::MutationsSnapshot::MutationsSnapshot(Params params_, MutationCounters counters_, MutationsByVersion mutations_)
    : MutationsSnapshotBase(std::move(params_), std::move(counters_), {})
    , mutations_by_version(std::move(mutations_))
{
}

MutationCommands StorageSimpleReplicatedMergeTree::MutationsSnapshot::getOnFlyMutationCommandsForPart(const DataPartPtr & part) const
{
    MutationCommands result;

    const Int64 part_data_version = part->info.getDataVersion();
    const Int64 part_metadata_version = part->getMetadataVersion();

    /// A mutation of a part reads the source part with the commands of the mutations up to the version of its result,
    /// see `MutateTask::prepare`: a later mutation is applied by its own task, after the mutations between them.
    /// The task also has the metadata as of that version, see `getMetadataAsOfDataVersion`.
    const Int64 max_mutation_version = getMaxMutationVersionForPartition(params, part->info.getPartitionId());

    for (const auto & [mutation_version, mutation] : mutations_by_version | std::views::reverse)
    {
        if (mutation_version > max_mutation_version)
            continue;

        /// A mutation that is removed from Keeper was done on all replicas. It is for the parts that were replaced by it
        /// and that the query has taken before that. The parts that have appeared later do not get its commands:
        /// they would stop getting them when the mutation is forgotten.
        if (mutation.is_removed && mutation_version <= part_data_version)
            continue;

        if (mutation.alter_version != -1)
        {
            /// The commands of a mutation that belongs to an ALTER of metadata are applied to the parts
            /// that were written with the older metadata, regardless of their data version: a part with the older metadata
            /// can be attached after the ALTER, and its data version is greater than the version of the mutation.
            /// And the mutation is not applied if the query uses the older metadata.
            if (mutation.alter_version > params.metadata_version)
                continue;

            if (mutation.alter_version > part_metadata_version)
                addSupportedCommands(*mutation.commands, mutation_version, result);
        }
        else if (mutation_version > part_data_version)
        {
            addSupportedCommands(*mutation.commands, mutation_version, result);
        }
    }

    /// A command with `IN PARTITION` is applied only to the partitions that it names.
    filterCommandsOutsidePartition(result, part->info.getOriginalPartitionId());

    std::reverse(result.begin(), result.end());
    return result;
}

NameSet StorageSimpleReplicatedMergeTree::MutationsSnapshot::getColumnsChangedOnFly() const
{
    NameSet res = getColumnsUpdatedInPatches();
    if (!hasDataMutations() && !hasAlterMutations() && !hasMetadataMutations())
        return res;

    for (const auto & [version, mutation] : mutations_by_version)
        addColumnsChangedOnFly(*mutation.commands, res);

    return res;
}

MergeTreeData::MutationsSnapshotPtr StorageSimpleReplicatedMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    MutationCounters snapshot_counters;
    MutationsSnapshot::MutationsByVersion snapshot_mutations;

    /// The parts of the query are already taken, and a mutation can be finished before its commands are taken.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_mutations_snapshot);

    /// A finished mutation is applied to all parts of the working set, but the parts of the query are taken before the mutations:
    /// a mutation could be finished in between, and the query still has the parts that were replaced by it.
    /// So a finished mutation is skipped only if all parts of the query have it applied. If the versions of the parts are not known,
    /// all mutations are taken, and the commands are chosen for every part by its version, see `getOnFlyMutationCommandsForPart`.
    Int64 min_part_data_version = std::numeric_limits<Int64>::min();
    if (params.min_part_data_versions)
    {
        min_part_data_version = std::numeric_limits<Int64>::max();
        for (const auto & [partition_id, version] : *params.min_part_data_versions)
            min_part_data_version = std::min(min_part_data_version, version);
    }

    std::lock_guard lock(state_mutex);

    /// The commands of an ALTER of metadata are applied on the fly to the parts that are written with the older metadata.
    /// It is needed even if the mutation of the ALTER is finished: a part with the older metadata can be attached after that.
    const bool need_metadata_mutations = params.min_part_metadata_version < params.metadata_version;

    if (!params.need_data_mutations && !params.need_alter_mutations && !need_metadata_mutations)
        return std::make_shared<MutationsSnapshot>(params, std::move(snapshot_counters), std::move(snapshot_mutations));

    /// Note: the limits of `params.max_mutation_versions` are for partitions, and a partition without a limit has all mutations,
    /// so they are applied when the commands are chosen for a part, see `getOnFlyMutationCommandsForPart`.
    auto add_mutation = [&](Int64 version, const MutationEntry & mutation, bool is_done, bool is_removed)
    {
        /// A removed mutation is only for the parts from before it.
        if (is_removed && version <= min_part_data_version)
            return;

        if (mutation.alter_version != -1)
        {
            if (mutation.alter_version > params.metadata_version || mutation.alter_version <= params.min_part_metadata_version)
                return;
        }
        else if (is_done && version <= min_part_data_version)
        {
            return;
        }

        if (IMutationsSnapshot::needIncludeMutationToSnapshot(params, *mutation.commands))
        {
            snapshot_mutations.emplace(version, MutationsSnapshot::Mutation{
                .commands = mutation.commands, .alter_version = mutation.alter_version, .is_removed = is_removed});
            incrementMutationsCounters(snapshot_counters, *mutation.commands);
        }
    };

    for (const auto & [version, mutation] : mutations)
        add_mutation(version, mutation, mutation.is_done, /*is_removed=*/ false);

    /// A mutation that is done on all replicas can be removed from Keeper while the query has the parts that were replaced by it:
    /// such parts are from before the mutation was done on this replica, as above.
    for (const auto & [version, mutation] : removed_mutations)
        add_mutation(version, mutation, /*is_done=*/ true, /*is_removed=*/ true);

    return std::make_shared<MutationsSnapshot>(params, std::move(snapshot_counters), std::move(snapshot_mutations));
}


/// ---------------------------------------------------------------------------------------------------------------------
/// ALTER of metadata
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::alter(
    const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::alter");
    assertCanWrite();

    auto table_id = getStorageID();
    const auto & query_settings = query_context->getSettingsRef();

    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    StorageInMemoryMetadata future_metadata = *metadata_snapshot;
    KeyDescription old_sorting_key = future_metadata.sorting_key;

    removeImplicitStatistics(future_metadata.columns);
    auto old_settings = getSettings();
    auto settings_defaults = getDefaultSettings();
    commands.apply(future_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], settings_defaults.get());

    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(future_metadata, *old_settings);
    addImplicitStatistics(future_metadata.columns, auto_statistics_types);

    /// The settings that the table would have after the query: the defaults with the settings of the table over them,
    /// see `MergeTreeData::changeSettings`. A table with a setting that the engine does not support is not loaded,
    /// so a query that turns such a setting on is rejected (it can be `MODIFY SETTING`, and also `RESET SETTING`
    /// if the setting is turned on in the configuration of the server): otherwise the table could not be attached again.
    {
        auto future_settings = getDefaultSettings();
        if (future_metadata.hasSettingsChanges())
        {
            const auto settings_changes_ast = future_metadata.getSettingsChanges();
            future_settings->applyChangesLeavingDiskUnresolved(settings_changes_ast->as<const ASTSetQuery &>().changes);
        }
        checkSettingsAreSupported(*future_settings);
    }

    checkMetadataDoesNotExceedMaxQuerySize(table_id, future_metadata, query_context);

    /// The settings and the comment of the table are not replicated: they are changed only on this replica.
    if (commands.areNonReplicatedAlterCommands())
    {
        auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        changeSettings(future_metadata.getSettingsChanges(), table_lock_holder);

        /// The fields derived from the settings are set by `changeSettings`, keep them.
        auto committed_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        future_metadata.escape_index_filenames = committed_metadata->escape_index_filenames;
        for (auto & index : future_metadata.secondary_indices)
            index.escape_filenames = committed_metadata->escape_index_filenames;

        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(future_metadata);
        }

        try
        {
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/ true);
        }
        catch (...)
        {
            changeSettings(old_metadata->getSettingsChanges(), table_lock_holder);
            setInMemoryMetadata(*old_metadata);
            throw;
        }
        return;
    }

    if (!query_settings[Setting::allow_suspicious_primary_key]
        && MergeTreeData::sortingKeyChanged(old_sorting_key, future_metadata.sorting_key))
        MergeTreeData::verifySortingKey(future_metadata.sorting_key);

    /// The definitions are written into Keeper and compared with what the other replicas have,
    /// so their text must not depend on the parentheses the user has written around them.
    auto ast_to_str = [](ASTPtr query) -> String
    {
        if (!query)
            return "";
        return query->formatIgnoringRedundantParentheses();
    };

    auto zookeeper = getZooKeeper();

    /// Make sure that all mutations are known: the commands of the query are checked against the mutations that are not finished.
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->mutations = true;
        changes_in_keeper->metadata = true;
    }
    syncWithKeeper(zookeeper);

    auto current_metadata = getInMemoryMetadataPtr(query_context, false);
    if (current_metadata->getMetadataVersion() != metadata_snapshot->getMetadataVersion())
        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
            "The metadata of the table was changed concurrently by another replica. You can retry this query");

    {
        auto unfinished_mutations = getUnfinishedMutationCommands();
        for (const auto & command : commands)
            if (command.isDropOrRename())
                checkDropOrRenameCommandDoesntAffectInProgressMutations(command, unfinished_mutations, query_context);
    }

    ReplicatedMergeTreeTableMetadata future_metadata_in_keeper(*this, current_metadata);

    if (ast_to_str(future_metadata.sorting_key.definition_ast) != ast_to_str(current_metadata->sorting_key.definition_ast))
        future_metadata_in_keeper.sorting_key = ast_to_str(extractKeyExpressionList(future_metadata.sorting_key.definition_ast));

    if (ast_to_str(future_metadata.sampling_key.definition_ast) != ast_to_str(current_metadata->sampling_key.definition_ast))
        future_metadata_in_keeper.sampling_expression = ast_to_str(extractKeyExpressionList(future_metadata.sampling_key.definition_ast));

    if (ast_to_str(future_metadata.partition_key.definition_ast) != ast_to_str(current_metadata->partition_key.definition_ast))
        future_metadata_in_keeper.partition_key = ast_to_str(extractKeyExpressionList(future_metadata.partition_key.definition_ast));

    if (ast_to_str(future_metadata.table_ttl.definition_ast) != ast_to_str(current_metadata->table_ttl.definition_ast))
    {
        if (future_metadata.table_ttl.definition_ast)
            future_metadata_in_keeper.ttl_table = ast_to_str(future_metadata.table_ttl.definition_ast);
        else
            future_metadata_in_keeper.ttl_table = "";
    }

    String new_indices_str = future_metadata.secondary_indices.explicitToString();
    if (new_indices_str != current_metadata->secondary_indices.explicitToString())
        future_metadata_in_keeper.skip_indices = new_indices_str;

    String new_projections_str = future_metadata.projections.toString();
    if (new_projections_str != current_metadata->projections.toString())
        future_metadata_in_keeper.projections = new_projections_str;

    String new_constraints_str = future_metadata.constraints.toString();
    if (new_constraints_str != current_metadata->constraints.toString())
        future_metadata_in_keeper.constraints = new_constraints_str;

    const String new_metadata_str = future_metadata_in_keeper.toString();
    const String new_columns_str = future_metadata.columns.toString(true);
    const Int32 current_metadata_version = current_metadata->getMetadataVersion();
    const Int32 new_metadata_version = current_metadata_version + 1;

    auto mutation_commands = commands.getMutationCommands(
        *current_metadata, query_settings[Setting::materialize_ttl_after_modify], query_context, /*with_alters=*/ false,
        (*old_settings)[MergeTreeSetting::share_nested_offsets]);

    if (!mutation_commands.empty() && !query_settings[Setting::allow_nondeterministic_mutations])
    {
        if (auto virtual_column_name = MutationsInterpreter::findNonDeterministicVirtualColumn(
                shared_from_this(), mutation_commands, query_context, std::make_shared<StorageInMemoryMetadata>(future_metadata)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The source storage is replicated so ALTER statements that rebuild data must use only deterministic expressions. "
                "Virtual column '{}', read by a projection the ALTER may rebuild, is non-deterministic: "
                "its value may differ between replicas, see allow_nondeterministic_mutations setting", *virtual_column_name);
    }

    /// The settings and the comment are changed only on this replica.
    bool settings_are_changed = ast_to_str(current_metadata->getSettingsChanges()) != ast_to_str(future_metadata.getSettingsChanges());
    bool comment_is_changed = current_metadata->comment != future_metadata.comment;

    if (settings_are_changed || comment_is_changed)
    {
        StorageInMemoryMetadata metadata_copy = *current_metadata;
        if (settings_are_changed)
            metadata_copy.setSettingsChanges(future_metadata.getSettingsChanges());
        if (comment_is_changed)
            metadata_copy.setComment(future_metadata.comment);

        checkMetadataDoesNotExceedMaxQuerySize(table_id, metadata_copy, query_context);

        if (settings_are_changed)
            changeSettings(metadata_copy.getSettingsChanges(), table_lock_holder);

        if (comment_is_changed)
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(metadata_copy);
        }

        try
        {
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, metadata_copy, /*validate_new_create_query=*/ true);
        }
        catch (...)
        {
            if (settings_are_changed)
                changeSettings(current_metadata->getSettingsChanges(), table_lock_holder);
            if (comment_is_changed)
                setInMemoryMetadata(*current_metadata);
            throw;
        }
    }

    /// The requests that update the metadata. If the version of the metadata node is different,
    /// the replica has not applied some ALTER yet, or another ALTER is being executed at the same time.
    Coordination::Requests metadata_ops;
    metadata_ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), new_metadata_str, current_metadata_version));
    metadata_ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "columns"), new_columns_str, -1));

    /// The parts that are written with the previous metadata cannot be added to the table after the ALTER if it drops or renames something:
    /// the mutation of the ALTER would not be applied to them. The inserts check the version of this node.
    /// It is not about the commands like `CLEAR COLUMN`: they do not change the metadata.
    if (std::ranges::any_of(mutation_commands, [](const MutationCommand & command) { return command.isDropOrRename() && !command.clear; }))
        metadata_ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "incompatible_alter"), toString(new_metadata_version), -1));

    if (auto txn = query_context->getZooKeeperMetadataTransaction())
    {
        /// The table is in a Replicated database: the metadata of the database is updated in the same transaction.
        txn->moveOpsTo(metadata_ops);

        String metadata_path_in_database = zkutil::joinZooKeeperPath(txn->getDatabaseZooKeeperPath(), "metadata", escapeForFileName(table_id.table_name));
        auto ast = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, query_context);
        applyMetadataChangesToCreateQuery(ast, future_metadata, query_context);
        metadata_ops.emplace_back(zkutil::makeSetRequest(metadata_path_in_database, getObjectDefinitionFromCreateQuery(ast), -1));
    }

    auto throw_if_metadata_changed = [&](Coordination::Error code, size_t failed_request_index)
    {
        if (code == Coordination::Error::ZBADVERSION && failed_request_index == 0)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                "The metadata of the table was changed concurrently by another replica, "
                "or this replica has not applied one of the previous ALTER queries yet. You can retry this query");

        throw Coordination::Exception::fromMessage(code, "Cannot assign the ALTER because of an error of Keeper");
    };

    std::optional<Int64> mutation_version;

    if (mutation_commands.empty())
    {
        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(metadata_ops, responses);
        if (code != Coordination::Error::ZOK)
            throw_if_metadata_changed(code, zkutil::getFailedOpIndex(code, responses));
    }
    else
    {
        stopDelayingMergesAfterStartup();
        delayMutationOrThrowIfNeeded(nullptr, query_context);

        const String mutations_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");

        resolvePartitionIdsOfScopedCommands(mutation_commands, query_context);

        MutationEntry entry;
        entry.create_time = time(nullptr);
        entry.source_replica = replica_name;
        entry.commands = std::make_shared<MutationCommands>(mutation_commands);
        entry.alter_version = new_metadata_version;

        /// The parts that this mutation is not applied to yet are merged and mutated with the metadata that the ALTER replaces,
        /// see `getMetadataAsOfDataVersion`.
        /// The transaction checks the version of the `metadata` node, and the `columns` node is changed only along with it,
        /// so if the transaction succeeds, these values are the metadata of that version.
        Coordination::Stat previous_metadata_stat;
        entry.previous_metadata = zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), &previous_metadata_stat);
        entry.previous_columns = zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "columns"));
        if (previous_metadata_stat.version != current_metadata_version)
            throw_if_metadata_changed(Coordination::Error::ZBADVERSION, 0);

        Int64 version = 0;
        size_t failed_request_index = 0;
        MutationBeingCreated mutation_being_created(*this);

        /// The mutation is created in the same transaction that changes the metadata.
        auto code = commitWithBlockNumbers(
            1,
            [&](size_t, const String & placeholder, Coordination::Requests & ops)
            {
                ops.insert(ops.end(), metadata_ops.begin(), metadata_ops.end());
                ops.emplace_back(zkutil::makeSetRequest(mutations_path, "", -1));
                ops.emplace_back(zkutil::makeCreateRequest(
                    zkutil::joinZooKeeperPath(mutations_path, placeholder), entry.toString(), zkutil::CreateMode::Persistent));
            },
            version,
            failed_request_index);

        if (code != Coordination::Error::ZOK)
            throw_if_metadata_changed(code, failed_request_index);

        mutation_version = version;

        LOG_INFO(log, "Created the mutation {} for the ALTER: {}", MutationEntry::znodeName(version), mutation_commands.toString(false));

        /// The mutation has to be known before the new metadata is applied.
        loadCreatedMutation(zookeeper, version);
    }

    LOG_INFO(log, "Updated the metadata of the table in Keeper to version {}", new_metadata_version);

    /// Apply the new metadata on this replica. The lock for ALTER is already held by the query.
    applyMetadataFromKeeper(zookeeper, new_metadata_str, new_columns_str, new_metadata_version, /*alter_lock_is_held=*/ true);
    loadIncompatibleAlterVersion(zookeeper);

    table_lock_holder.unlock();

    /// The ALTER is durable in Keeper, further DDL queries are serialized through Keeper.
    ddl_guard.reset();

    const UInt64 alter_sync = query_settings[Setting::alter_sync];

    if (alter_sync >= 2)
        waitForMetadataVersionOnReplicas(new_metadata_version, /*only_active=*/ alter_sync == 3, query_context);

    if (mutation_version && alter_sync > 0)
    {
        LOG_DEBUG(log, "Metadata changes applied. Will wait for data changes");
        background_operations_assignee.trigger();
        waitForMutation(*mutation_version, alter_sync, query_context);
        LOG_DEBUG(log, "Data changes applied");
    }
}

bool StorageSimpleReplicatedMergeTree::syncMetadataWithKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    const String metadata_path = zkutil::joinZooKeeperPath(zookeeper_path, "metadata");

    Coordination::WatchCallbackPtr watch;
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        watch = changes_in_keeper->metadata_watch;
    }

    Coordination::Stat stat;
    String metadata_str = zookeeper->getWatch(metadata_path, &stat, watch);

    {
        auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
        if (stat.version <= current_metadata->getMetadataVersion())
        {
            reportAppliedMetadataVersion(zookeeper);
            loadIncompatibleAlterVersion(zookeeper);
            return true;
        }
    }

    String columns_str = zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "columns"));

    /// The metadata and the columns are changed in one transaction but they are read by two requests.
    Coordination::Stat stat_after;
    zookeeper->get(metadata_path, &stat_after);
    if (stat_after.version != stat.version)
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->metadata = true;
        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "The metadata of the table was changed while it was being read from Keeper, will try again");
    }

    /// The mutation that belongs to an ALTER of the metadata is created by the transaction that changes the metadata,
    /// and it has to be known when the new metadata is applied, see `MutationsSnapshot`.
    /// So the mutations are loaded after the metadata is read: then they contain the mutation of that ALTER.
    syncMutationsWithKeeper(zookeeper);

    /// While the fail point is enabled, the replicas apply the metadata only of their own `ALTER` queries.
    bool postpone = false;
    fiu_do_on(FailPoints::simple_replicated_merge_tree_postpone_applying_metadata, { postpone = true; });
    if (postpone)
        return false;

    if (!applyMetadataFromKeeper(zookeeper, metadata_str, columns_str, stat.version, /*alter_lock_is_held=*/ false))
        return false;

    loadIncompatibleAlterVersion(zookeeper);
    return true;
}

void StorageSimpleReplicatedMergeTree::reportAppliedMetadataVersion(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The metadata is not applied concurrently, see `applyMetadataFromKeeper`.
    std::lock_guard lock(reported_metadata_version_mutex);

    auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
    const Int32 version = current_metadata->getMetadataVersion();
    if (reported_metadata_version >= version)
        return;

    LOG_INFO(log, "The metadata of version {} is applied but its version is not written to Keeper yet, writing it", version);
    zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "metadata_version"), toString(version));
    reported_metadata_version = version;
}

void StorageSimpleReplicatedMergeTree::loadIncompatibleAlterVersion(const zkutil::ZooKeeperPtr & zookeeper)
{
    Coordination::Stat stat;
    Int64 metadata_version_of_alter = parse<Int64>(zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "incompatible_alter"), &stat));

    /// The values are used by the inserts along with the metadata of the table,
    /// so they are updated only after the metadata of that ALTER is applied on this replica.
    auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
    if (current_metadata->getMetadataVersion() < metadata_version_of_alter)
        return;

    std::lock_guard lock(state_mutex);
    if (stat.version > incompatible_alter_node_version)
    {
        last_incompatible_alter_metadata_version = metadata_version_of_alter;
        incompatible_alter_node_version = stat.version;
    }
}

StorageInMemoryMetadata StorageSimpleReplicatedMergeTree::buildMetadataFromKeeper(
    const String & metadata_str, const String & columns_str, Int32 version, const StorageMetadataPtr & current_metadata, ContextPtr alter_context) const
{
    auto columns_from_keeper = ColumnsDescription::parse(columns_str);
    auto metadata_from_keeper = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_str,
        columns_from_keeper,
        current_metadata->add_minmax_index_for_numeric_columns,
        current_metadata->add_minmax_index_for_string_columns,
        getContext());

    const ReplicatedMergeTreeTableMetadata table_metadata(*this, current_metadata);
    auto metadata_diff = table_metadata.checkAndFindDiff(
        metadata_from_keeper, current_metadata->columns, current_metadata->virtuals, getStorageID().getNameForLogs(), getContext());

    StorageInMemoryMetadata new_metadata = metadata_diff.getNewMetadata(columns_from_keeper, current_metadata->virtuals, alter_context, *current_metadata);
    new_metadata.setMetadataVersion(version);

    /// Implicit statistics are not written to Keeper, so they are added again.
    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(new_metadata, *getSettings());
    addImplicitStatistics(new_metadata.columns, auto_statistics_types);

    return new_metadata;
}

StorageMetadataPtr StorageSimpleReplicatedMergeTree::getMetadataAsOfDataVersion(
    const StorageMetadataPtr & current_metadata, const DataPartsVector & source_parts, Int64 data_version,
    bool for_merge, String * unfillable_column) const
{
    Int64 max_source_metadata_version = 0;
    for (const auto & part : source_parts)
        max_source_metadata_version = std::max<Int64>(max_source_metadata_version, part->getMetadataVersion());

    String metadata_str;
    String columns_str;
    Int64 alter_version = -1;
    std::vector<std::pair<String, String>> renames_since_previous_metadata;

    {
        std::lock_guard lock(state_mutex);

        for (auto it = mutations.upper_bound(data_version); it != mutations.end(); ++it)
        {
            const auto & mutation = it->second;

            /// The metadata must not be older than the metadata that a source part is written with.
            if (mutation.alter_version == -1 || mutation.alter_version <= max_source_metadata_version)
                continue;

            /// The metadata of this replica is older than the next ALTER.
            if (mutation.alter_version > current_metadata->getMetadataVersion())
                return current_metadata;

            metadata_str = mutation.previous_metadata;
            columns_str = mutation.previous_columns;
            alter_version = mutation.alter_version;

            /// The renames of columns since the previous metadata, in their order, to find the current columns by the previous names.
            for (auto later = it; later != mutations.end(); ++later)
            {
                const auto & later_mutation = later->second;
                if (later_mutation.alter_version == -1 || later_mutation.alter_version > current_metadata->getMetadataVersion())
                    continue;

                for (const auto & command : *later_mutation.commands)
                    if (command.type == MutationCommand::RENAME_COLUMN)
                        renames_since_previous_metadata.emplace_back(command.column_name, command.rename_to);
            }
            break;
        }
    }

    /// There are no ALTER queries with mutations after this version. There can be ALTER queries without mutations
    /// (for example, the ones that add a column): they do not change how the data of a part is read.
    if (alter_version == -1)
        return current_metadata;

    LOG_TRACE(log, "A part with the data version {} is produced from the parts from {} to {} with the metadata of version {}, "
        "the metadata of the table has version {}",
        data_version, source_parts.front()->name, source_parts.back()->name, alter_version - 1, current_metadata->getMetadataVersion());

    auto metadata_as_of_data_version
        = buildMetadataFromKeeper(metadata_str, columns_str, static_cast<Int32>(alter_version - 1), current_metadata, getContext());

    auto get_current_name = [&](String name)
    {
        for (const auto & [from, to] : renames_since_previous_metadata)
            if (name == from)
                name = to;
        return name;
    };

    /// The names that the renaming can give to an identifier or take from it.
    NameSet renamed_names;
    for (const auto & [from, to] : renames_since_previous_metadata)
    {
        renamed_names.insert(from);
        renamed_names.insert(to);
    }

    /// Whether a lambda function in the expression has a parameter with one of these names. The renaming does not know
    /// which identifiers are the parameters of lambda functions: a column renamed to the name of a parameter would be
    /// captured by the parameter (`arrayMap(a -> a + b, ...)` with the column `b` that was `a` becomes `arrayMap(a -> a + a, ...)`),
    /// and a parameter with the name of a renamed column would be renamed.
    std::function<bool(const ASTPtr &)> has_lambda_parameter_with_renamed_name = [&](const ASTPtr & ast) -> bool
    {
        if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda" && function->arguments
            && !function->arguments->children.empty())
        {
            if (const auto * parameters = function->arguments->children.front()->as<ASTFunction>())
            {
                for (const auto & parameter : parameters->arguments ? parameters->arguments->children : ASTs{})
                    if (const auto * identifier = parameter->as<ASTIdentifier>(); identifier && renamed_names.contains(identifier->name()))
                        return true;
            }
        }

        return std::ranges::any_of(ast->children, has_lambda_parameter_with_renamed_name);
    };

    /// The expression of the current metadata with the previous names of the columns,
    /// or nullptr if it cannot be renamed faithfully (see `has_lambda_parameter_with_renamed_name`).
    auto rename_to_previous_names = [&](const ASTPtr & current_expression) -> ASTPtr
    {
        if (!renamed_names.empty() && has_lambda_parameter_with_renamed_name(current_expression))
            return nullptr;

        ASTPtr expression = current_expression->clone();
        for (const auto & [from, to] : renames_since_previous_metadata | std::views::reverse)
        {
            RenameColumnData rename_data{.column_name = to, .rename_to = from};
            RenameColumnVisitor(rename_data).visit(expression);
        }
        return expression;
    };

    auto format_expression = [](const ASTPtr & ast) { return ast ? ast->formatIgnoringRedundantParentheses() : String{}; };

    /// Whether an expression of the previous metadata (or an expression of the current one with the previous names of the columns)
    /// gives the same values with the previous metadata, which the merge uses, as with the current one, which the queries use.
    /// Every column that it refers to must be in both of them with the same type: otherwise the column
    /// was added later, or its values are read with another type than the queries read them now. And if the values of the column
    /// are calculated (it is an `ALIAS`, or some of the source parts do not have the column), they must be calculated
    /// by the same expression, whose columns are checked in the same way.
    std::function<bool(const ASTPtr &)> gives_same_values;

    /// The same for a column of the previous metadata. The results are remembered: a column can be used by many expressions.
    UnorderedMapWithMemoryTracking<String, bool> columns_with_same_values;
    auto column_has_same_values = [&](const String & previous_name) -> bool
    {
        const String current_name = get_current_name(previous_name);
        if (!metadata_as_of_data_version.columns.has(previous_name) || !current_metadata->columns.has(current_name))
            return false;

        const auto & previous_column = metadata_as_of_data_version.columns.get(previous_name);
        const auto & current_column = current_metadata->columns.get(current_name);

        if (!previous_column.type->equals(*current_column.type))
            return false;

        const bool is_stored = previous_column.default_desc.kind != ColumnDefaultKind::Alias
            && current_column.default_desc.kind != ColumnDefaultKind::Alias
            && std::ranges::all_of(source_parts, [&](const auto & part) { return part->getColumns().contains(previous_name); });

        if (is_stored)
            return true;

        if (previous_column.default_desc.kind != current_column.default_desc.kind
            || (previous_column.default_desc.expression == nullptr) != (current_column.default_desc.expression == nullptr))
            return false;

        if (!current_column.default_desc.expression)
            return true;

        const ASTPtr current_expression = rename_to_previous_names(current_column.default_desc.expression);
        return current_expression
            && format_expression(current_expression) == format_expression(previous_column.default_desc.expression)
            && gives_same_values(current_expression);
    };

    gives_same_values = [&](const ASTPtr & ast) -> bool
    {
        if (const auto * identifier = ast->as<ASTIdentifier>())
        {
            const auto argument = metadata_as_of_data_version.columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, identifier->name());
            if (!argument)
                return false;

            const String previous_name = argument->getNameInStorage();

            /// The expressions of the columns do not refer to each other in a cycle, and a column that is being checked
            /// is found here only if they do: then nothing is known about its values.
            auto [it, inserted] = columns_with_same_values.emplace(previous_name, false);
            if (!inserted)
                return it->second;

            const bool res = column_has_same_values(previous_name);
            columns_with_same_values[previous_name] = res;
            return res;
        }

        return std::ranges::all_of(ast->children, gives_same_values);
    };

    /// The previous metadata defines how the data of the source parts is read, but not what is removed from the data.
    /// An `ALTER` that changes a `TTL` (for example, `REMOVE TTL`) can create no mutation, so the previous `TTL` is not
    /// replaced by anything when the previous metadata is used, and the merge would remove rows by the rule that the table
    /// does not have anymore. And a `TTL` that is the same can give other values with the previous metadata: for example,
    /// if the type of a column that it refers to was changed, see `gives_same_values`. A `TTL` is kept only if the table has
    /// the same one now and it gives the same values, otherwise it is not applied until the mutations are applied to the part
    /// and it is merged with the current metadata.
    if (format_expression(metadata_as_of_data_version.table_ttl.definition_ast) != format_expression(current_metadata->table_ttl.definition_ast)
        || (metadata_as_of_data_version.table_ttl.definition_ast && !gives_same_values(metadata_as_of_data_version.table_ttl.definition_ast)))
        metadata_as_of_data_version.table_ttl = TTLTableDescription{};

    const auto current_column_ttls = current_metadata->columns.getColumnTTLs();
    for (const auto & [column_name, ttl_ast] : metadata_as_of_data_version.columns.getColumnTTLs())
    {
        auto current_ttl = current_column_ttls.find(column_name);
        if (current_ttl != current_column_ttls.end() && format_expression(current_ttl->second) == format_expression(ttl_ast)
            && gives_same_values(ttl_ast))
            continue;

        metadata_as_of_data_version.columns.modify(column_name, [](ColumnDescription & column) { column.ttl.reset(); });
        metadata_as_of_data_version.column_ttls_by_name.erase(column_name);
    }

    /// A merge writes the columns that some of the source parts do not have with their defaults (only a column that no source part has
    /// and that has no default is not written). An `ALTER` that changes or removes a default creates no mutation, so the previous default
    /// would be written instead of what the queries read from the parts that do not have the column, and the values that the queries see
    /// would change. So such a column gets the current default (or no default, if the column does not have it anymore).
    ///
    /// It is correct only if the current default gives the same values with the previous metadata: the column and the columns
    /// of the expression have the same types and (if their values are calculated) the same expressions as now,
    /// and the expression does not refer to a column that was added later, see `gives_same_values`.
    /// Otherwise the merge cannot write what the queries read now (for example, the type of the column was widened and the new default
    /// does not fit into the previous type). If no source part has the column, the merge leaves it out, see `try_leave_out`:
    /// it works also for a merge that was assigned before the `ALTER`. If some source parts have the column, it has to be written:
    /// the name of the column is returned in `unfillable_column`, and a merge of such parts is not assigned until the mutations
    /// are applied to them, see `selectAndAssignMerge`. (A merge that was assigned before the `ALTER` writes the previous default then:
    /// its source parts cannot be mutated anymore, and no value of the previous type gives the current default after the conversion.)
    /// The rest is about what a merge writes into the columns that its source parts do not have. A mutation is different:
    /// its commands are executed as of its version, so a command that reads such a column gets the default that the column had then
    /// (an `UPDATE ... WHERE v = 1` that was queued before the default or the type of `v` was changed), and a mutation
    /// does not write the columns that it does not change.
    if (!for_merge)
        return std::make_shared<const StorageInMemoryMetadata>(std::move(metadata_as_of_data_version));

    /// The columns whose values the merge needs to calculate something else: a key, an index, a projection, a `TTL`,
    /// a default of another column.
    std::optional<NameSet> columns_used_by_merge;
    auto is_used_by_merge = [&](const String & name) -> bool
    {
        if (!columns_used_by_merge)
        {
            auto & used = columns_used_by_merge.emplace();

            auto add_columns = [&](const Names & names)
            {
                for (const auto & used_name : names)
                {
                    used.insert(used_name);
                    if (const auto used_column = metadata_as_of_data_version.columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, used_name))
                        used.insert(used_column->getNameInStorage());
                }
            };

            std::function<void(const ASTPtr &)> add_identifiers = [&](const ASTPtr & ast)
            {
                if (!ast)
                    return;

                if (const auto * identifier = ast->as<ASTIdentifier>())
                    add_columns({identifier->name()});

                for (const auto & child : ast->children)
                    add_identifiers(child);
            };

            add_columns(metadata_as_of_data_version.getColumnsRequiredForSortingKey());
            add_columns(metadata_as_of_data_version.getColumnsRequiredForPartitionKey());
            add_columns(metadata_as_of_data_version.getColumnsRequiredForSampling());

            for (const auto & index : metadata_as_of_data_version.getSecondaryIndices())
                if (index.expression)
                    add_columns(index.expression->getRequiredColumns());

            for (const auto & projection : metadata_as_of_data_version.getProjections())
                add_columns(projection.getRequiredColumns());

            add_identifiers(metadata_as_of_data_version.table_ttl.definition_ast);

            for (const auto & other_column : metadata_as_of_data_version.columns)
            {
                add_identifiers(other_column.default_desc.expression);
                add_identifiers(other_column.ttl);
            }
        }

        return columns_used_by_merge->contains(name);
    };

    /// Whether a merge keeps the values of the columns that are not in its key as they are (it does not sum or aggregate them).
    const bool merge_keeps_values = merging_params.mode == MergingParams::Ordinary || merging_params.mode == MergingParams::Replacing
        || merging_params.mode == MergingParams::Collapsing || merging_params.mode == MergingParams::VersionedCollapsing;

    for (const auto & column : metadata_as_of_data_version.columns.getAllPhysical())
    {
        const size_t num_parts_with_column = static_cast<size_t>(
            std::ranges::count_if(source_parts, [&](const auto & part) { return part->getColumns().contains(column.name); }));

        /// A summing or an aggregating merge combines the values of the column with its type as of the metadata of the merge.
        /// If the type was changed later (for example, widened), the queries combine the values with the current type:
        /// the sum of `UInt8` values `200` and `201` is `145`, and the sum of the same values as `UInt16` is `401`.
        /// Then the parts are merged after the mutations are applied to them.
        if (!merge_keeps_values && num_parts_with_column > 0 && unfillable_column && unfillable_column->empty())
        {
            const String current_name = get_current_name(column.name);
            if (current_metadata->columns.hasPhysical(current_name)
                && !current_metadata->columns.get(current_name).type->equals(*column.type))
            {
                LOG_DEBUG(log, "The type of the column {} was changed after the metadata of version {}, and the merge would combine "
                    "its values with the previous type", column.name, alter_version - 1);
                *unfillable_column = column.name;
            }
        }

        /// All values of the column are read from the parts.
        if (num_parts_with_column == source_parts.size())
            continue;

        const auto previous_column = metadata_as_of_data_version.columns.get(column.name);
        const bool has_previous_default = previous_column.default_desc.expression != nullptr;

        /// The merge does not write a column that no source part has and that has no default.
        const bool is_written = num_parts_with_column > 0 || has_previous_default;

        const String current_name = get_current_name(column.name);

        /// The column was removed later: what the merge writes into it is not read.
        if (!current_metadata->columns.has(current_name))
            continue;

        const auto & current_column = current_metadata->columns.get(current_name);
        const auto & current_default = current_column.default_desc;

        /// The column is not stored in the parts anymore (`ALIAS`, `EPHEMERAL`): what the merge writes into it is not read.
        if (current_default.kind != ColumnDefaultKind::Default && current_default.kind != ColumnDefaultKind::Materialized)
            continue;

        auto cannot_fill = [&]
        {
            LOG_DEBUG(log, "The values of the column {} for the parts that do not have it cannot be written with the metadata of version {} "
                "as the queries read them with the metadata of version {}", column.name, alter_version - 1, current_metadata->getMetadataVersion());

            if (unfillable_column && unfillable_column->empty())
                *unfillable_column = column.name;
        };

        /// If no source part has the column, the merge can leave it out of its result as well (a column without a default
        /// that no source part has is not written): then the queries keep calculating its values with the current metadata,
        /// whatever its type and its default are now. It is possible only if the merge does not need the values of the column itself:
        /// to calculate something else, see `is_used_by_merge`, or to combine them (a summing or an aggregating merge).
        auto try_leave_out = [&]
        {
            if (num_parts_with_column != 0 || !merge_keeps_values || is_used_by_merge(column.name))
                return false;

            if (has_previous_default)
                metadata_as_of_data_version.columns.modify(
                    column.name, [](ColumnDescription & description) { description.default_desc = ColumnDefault{}; });
            return true;
        };

        /// The type of the column was changed, and the mutation that converts its values is not applied to the parts yet:
        /// a default value of the current type can have no counterpart of the previous type.
        if (!current_column.type->equals(*previous_column.type))
        {
            if (is_written && !try_leave_out())
                cannot_fill();
            continue;
        }

        if (!current_default.expression)
        {
            /// The column has no default anymore (`REMOVE DEFAULT`): the queries read the default value of its type
            /// from the parts that do not have the column, and the merge writes it.
            if (has_previous_default)
                metadata_as_of_data_version.columns.modify(
                    column.name, [](ColumnDescription & description) { description.default_desc = ColumnDefault{}; });
            continue;
        }

        /// The column has got its first default, and the merge does not write the column: the queries keep reading the current default.
        if (!is_written)
            continue;

        /// The current default refers to the columns by their current names, so it is renamed back to the previous names.
        const ASTPtr expression = rename_to_previous_names(current_default.expression);

        /// The same expression can give other values as well: for example, if the type of a column that it refers to was changed.
        if (!expression || !gives_same_values(expression))
        {
            if (!try_leave_out())
                cannot_fill();
            continue;
        }

        if (has_previous_default && previous_column.default_desc.kind == current_default.kind
            && format_expression(expression) == format_expression(previous_column.default_desc.expression))
            continue;

        /// The kind is taken as well: `DEFAULT` can be changed to `MATERIALIZED` and back.
        metadata_as_of_data_version.columns.modify(column.name, [&](ColumnDescription & description)
        {
            description.default_desc.kind = current_default.kind;
            description.default_desc.expression = expression;
        });
    }

    /// The columns that were added later are not in the previous metadata at all, so the merge does not write them,
    /// and the queries calculate their defaults for the rows of the merged part. It is the same only if the merge keeps the values
    /// as they are: a summing or an aggregating merge combines the defaults of several rows into one row (the sum of `DEFAULT 1`
    /// of two rows is `2`), and the queries would see the default of one row instead. Such a column cannot be written
    /// with the previous metadata, so the parts are merged after the mutations are applied to them.
    /// A column without a default expression gets the default value of its type, which a summing or an aggregating merge
    /// of several such values does not change.
    if (!merge_keeps_values && unfillable_column && unfillable_column->empty())
    {
        NameSet current_names_of_previous_columns;
        for (const auto & previous_column : metadata_as_of_data_version.columns)
            current_names_of_previous_columns.insert(get_current_name(previous_column.name));

        for (const auto & current_column : current_metadata->columns)
        {
            const auto & current_default = current_column.default_desc;
            if (current_default.kind != ColumnDefaultKind::Default && current_default.kind != ColumnDefaultKind::Materialized)
                continue;

            if (!current_default.expression || current_names_of_previous_columns.contains(current_column.name))
                continue;

            LOG_DEBUG(log, "The column {} was added after the metadata of version {}, and the merge would combine its defaults "
                "that the queries calculate for every row of the parts", current_column.name, alter_version - 1);
            *unfillable_column = current_column.name;
            break;
        }
    }

    return std::make_shared<const StorageInMemoryMetadata>(std::move(metadata_as_of_data_version));
}

bool StorageSimpleReplicatedMergeTree::applyMetadataFromKeeper(
    const zkutil::ZooKeeperPtr & zookeeper, const String & metadata_str, const String & columns_str, Int32 version, bool alter_lock_is_held)
{
    DDLGuardPtr background_ddl_guard;
    TableLockHolder table_lock_holder;
    std::optional<AlterLockHolder> alter_lock_holder;

    if (!alter_lock_is_held)
    {
        /// The locks can be held by a query that waits for the synchronization of this replica with Keeper
        /// (for example, by the query that attaches the table), so do not wait for them for a long time: the metadata will be applied later.
        static constexpr Poco::Timespan::TimeDiff lock_timeout_microseconds = 100 * 1000;
        const Poco::Timespan lock_timeout(lock_timeout_microseconds);

        background_ddl_guard = DatabaseCatalog::instance().tryGetDDLGuardForStorage(
            shared_from_this(), lock_timeout, [this] { return !shutdown_called; });

        if (!background_ddl_guard)
        {
            LOG_DEBUG(log, "Cannot acquire the DDL guard to apply the metadata of version {}, will try again", version);
            return false;
        }

        table_lock_holder = tryLockForShare(RWLockImpl::NO_QUERY, lock_timeout);
        if (!table_lock_holder)
        {
            LOG_DEBUG(log, "Cannot lock the table to apply the metadata of version {}, will try again", version);
            return false;
        }

        alter_lock_holder = tryLockForAlter(lock_timeout);
        if (!alter_lock_holder)
        {
            LOG_DEBUG(log, "Cannot lock the table for ALTER to apply the metadata of version {}, will try again", version);
            return false;
        }
    }

    auto current_metadata_handle = getInMemoryMetadataPtr(getContext(), false);
    StorageMetadataPtr current_metadata = current_metadata_handle;

    if (version <= current_metadata->getMetadataVersion())
        return true;

    LOG_INFO(log, "The metadata of the table was changed in Keeper to version {}. Applying the changes on this replica", version);

    auto table_id = getStorageID();
    ContextPtr alter_context = getContext();

    Coordination::Requests replica_ops;
    replica_ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "metadata_version"), toString(version), -1));

    auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    const bool is_in_replicated_database = database->getEngineName() == "Replicated";

    if (is_in_replicated_database)
    {
        /// The requests are executed by the database when it commits the change of the table.
        auto mutable_alter_context = Context::createCopy(getContext());
        const auto * replicated = dynamic_cast<const DatabaseReplicated *>(database.get());
        mutable_alter_context->makeQueryContext();
        auto alter_txn = std::make_shared<ZooKeeperMetadataTransaction>(
            zookeeper, replicated->getZooKeeperPath(), /*is_initial_query=*/ false, /*task_zk_path=*/ "");
        mutable_alter_context->initZooKeeperMetadataTransaction(alter_txn);
        alter_context = mutable_alter_context;

        for (auto & op : replica_ops)
            alter_txn->addOp(std::move(op));
        replica_ops.clear();
    }

    const StorageInMemoryMetadata & old_metadata = *current_metadata;
    StorageInMemoryMetadata new_metadata = buildMetadataFromKeeper(metadata_str, columns_str, version, current_metadata, alter_context);

    /// Even if the keys didn't change, they have to be initialized again, because the types of their columns could change.
    checkTTLExpressions(new_metadata, old_metadata);
    setPropertiesAndResetSerializationHints(new_metadata, old_metadata);

    {
        /// The version in memory and the version in Keeper are changed together with respect to `reportAppliedMetadataVersion`.
        std::lock_guard report_lock(reported_metadata_version_mutex);

        try
        {
            database->alterTable(alter_context, table_id, new_metadata, /*validate_new_create_query=*/ false);
        }
        catch (...)
        {
            LOG_ERROR(log, "Failed to apply the metadata of version {}, reverting the changes", version);
            setPropertiesAndResetSerializationHints(old_metadata, new_metadata);
            throw;
        }

        if (!replica_ops.empty())
        {
            try
            {
                zookeeper->multi(replica_ops);
            }
            catch (...)
            {
                /// The metadata is applied on this replica, but the other replicas do not know about it:
                /// an ALTER that waits for this replica would wait until the server is restarted.
                /// The version is written to Keeper by the next synchronization, see `syncMetadataWithKeeper`.
                {
                    std::lock_guard lock(changes_in_keeper->mutex);
                    changes_in_keeper->metadata = true;
                }
                sync_task->schedule();
                throw;
            }
        }

        reported_metadata_version = version;
    }

    LOG_INFO(log, "Applied the metadata of version {}", version);

    {
        std::lock_guard lock(metadata_apply_mutex);
        metadata_applied.notify_all();
    }

    /// The parts can be merged and mutated with the new metadata.
    background_operations_assignee.trigger();
    return true;
}

void StorageSimpleReplicatedMergeTree::waitForMetadataVersionOnReplicas(Int32 version, bool only_active, ContextPtr query_context)
{
    auto zookeeper = getZooKeeper();
    const Int64 inactive_timeout_seconds = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    Stopwatch watch;

    /// The query waits for the replicas that exist when the wait starts, as the waits for mutations and merges do:
    /// a replica that is created later applies the metadata from Keeper when it is initialized, it is not what the query asked for.
    /// It is also true for a replica that is dropped and created again with the same name, see `getReplicasToWait`.
    const ReplicasToWait replicas_to_wait = getReplicasToWait(zookeeper, query_context);

    while (true)
    {
        checkCanContinueWaiting(query_context);

        Strings unfinished_replicas;
        Strings unfinished_inactive_replicas;
        for (const auto & [replica, _] : replicas_to_wait)
        {
            /// A replica that is removed in the meantime is not waited for.
            String version_str;
            if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "metadata_version"), version_str))
                continue;

            if (parse<Int32>(version_str) >= version)
                continue;

            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
                unfinished_replicas.push_back(replica);
            else
                unfinished_inactive_replicas.push_back(replica);
        }

        /// The state that was read can belong to a replica that is dropped and created again with the same name in the meantime.
        if (!unfinished_replicas.empty() || !unfinished_inactive_replicas.empty())
        {
            const NameSet remaining_replicas = getRemainingReplicasToWait(zookeeper, replicas_to_wait);
            std::erase_if(unfinished_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
            std::erase_if(unfinished_inactive_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
        }

        if (unfinished_replicas.empty() && unfinished_inactive_replicas.empty())
            return;

        if (unfinished_replicas.empty() && only_active)
            return;

        if (unfinished_replicas.empty() && inactive_timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(inactive_timeout_seconds))
            throw Exception(ErrorCodes::UNFINISHED,
                "The ALTER is not finished because some replicas are inactive right now: {}. It will be applied by them when they become active",
                fmt::join(unfinished_inactive_replicas, ", "));

        sleepForMilliseconds(100);
    }
}

}
