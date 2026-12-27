#include <Interpreters/KeeperPathOwner.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/StorageKeeperMap.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageTableProxy.h>

#include <algorithm>
#include <array>
#include <optional>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNFINISHED;
}

namespace FailPoints
{
    extern const char keeper_path_fail_to_withdraw_table_name[];
}

namespace Setting
{
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
}

namespace
{

const char * getOwnerTag(KeeperPathKind kind)
{
    switch (kind)
    {
        case KeeperPathKind::ReplicatedTable: return "ReplicatedMergeTree";
        case KeeperPathKind::KeeperMapTable: return "KeeperMap";
        case KeeperPathKind::ReplicatedDatabase: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A Replicated database does not write its name to the root node of its path in Keeper");
}

struct RecordedOwner
{
    KeeperPathKind kind;
    QualifiedTableName name;
};

/// The name of the table from the value of a root node, or of the node that a `KeeperMap` table registers itself with,
/// if the value has it.
std::optional<RecordedOwner> tryParseOwner(const String & value)
{
    for (auto kind : {KeeperPathKind::ReplicatedTable, KeeperPathKind::KeeperMapTable})
    {
        ReadBufferFromString in(value);
        RecordedOwner owner{.kind = kind, .name = {}};

        if (!checkString(getOwnerTag(kind), in) || !checkString("\ndatabase: ", in))
            continue;
        readEscapedString(owner.name.database, in);
        if (!checkString("\ntable: ", in))
            continue;
        readEscapedString(owner.name.table, in);
        if (!checkChar('\n', in))
            continue;

        return owner;
    }

    return {};
}

/// What the path and the nodes around it have in Keeper.
struct KeeperPathState
{
    /// The nodes of the path belong to another identity of Keeper, and this server may not read them.
    bool is_unreadable = false;

    /// The nodes of the path were created or removed while they were read, so what is read does not tell the state of the path.
    bool is_changing = false;

    /// The part of the path that is the path of another object, if there is one.
    String enclosing_object_path;

    /// The parts of the path above it that do not exist, from the top, and the node `metadata` of every part
    /// that exists without such a node, see `KeeperPathConditions`.
    VectorWithMemoryTracking<String> absent_ancestors;
    VectorWithMemoryTracking<String> absent_metadata_of_ancestors;

    bool exists = false;
    String value;
    Int32 num_children = 0;

    /// `czxid` of the path and of its node `metadata`, see `KeeperPathObject`. Zero if there is no such node.
    Int64 czxid = 0;
    Int64 metadata_czxid = 0;

    /// The nodes inside the path that tell what it is.
    bool has_replicas = false;
    bool has_dropped = false;
    bool has_metadata = false;
    bool has_metadata_dropped = false;
    bool has_counter = false;
    /// The node `max_log_ptr` with a number, see `isValueOfMaxLogPtr`.
    bool has_max_log_ptr = false;

    /// The name that a `Replicated` database keeps in its path.
    String database_name;
    /// The names that the tables that use the path keep in their own nodes: the replicas of a replicated table
    /// in their nodes `table_name`, and the `KeeperMap` tables in the nodes that they register themselves with.
    /// A table that is being renamed, or is renamed and has not written the name that it has yet, has no name there,
    /// see `NamesOfRenamedTablesInKeeper`.
    VectorWithMemoryTracking<QualifiedTableName> user_table_names;
};

/// Whether the value of a node tells that the node is the root of the path of an object.
bool isValueOfObjectRoot(const String & value)
{
    return DatabaseReplicated::isRootNodeValue(value) || tryParseOwner(value).has_value();
}

/// Whether the value of a node `max_log_ptr` is the one of a `Replicated` database: the number of the last entry of its log.
///
/// A `Replicated` database of a version that does not write the mark to the root node gets the mark only when a replica
/// is added to it, so until then it is known by the nodes inside its path: `replicas`, `counter` and `max_log_ptr`.
/// The names of these nodes are not enough. The root node of a table has any name, so a user who may create tables
/// can create nodes with these names inside a path that others use, and every path inside it would be refused then.
/// But the root node of a table has no number in it: it is empty, or it has the name of the table.
bool isValueOfMaxLogPtr(const String & value)
{
    return !value.empty() && std::ranges::all_of(value, isNumericASCII);
}

/// Whether the value of a node `metadata` is the definition of a replicated table or of a `KeeperMap` table.
/// A node with this name and with another value is a node above the path of some object, or the path of an object itself.
/// Such a node is created by whoever defines an object with a path through it. So it does not tell that the node above it
/// is the path of an object: otherwise it would close all the paths through that node.
bool isValueOfTableMetadata(const String & value)
{
    return value.starts_with("metadata format version: ") || value.starts_with("KeeperMap metadata format version: ");
}

/// A read of a batch reports its failure in its own response, and the batch as a whole reports only the first one.
/// A node is either read or absent. Anything else is an exception, as it is for a single read:
/// `ZNOAUTH` of a node that this server may not read makes the path unreadable, see `checkAccessToKeeperPath`.
void throwIfNeitherReadNorAbsent(Coordination::Error error, const String & node_path)
{
    if (error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
        throw Coordination::Exception::fromPath(error, node_path);
}

/// Whether two reads of a node have found the same node with the same set of nodes inside, or no node both times.
bool isSameNodeWithSameChildren(
    Coordination::Error error_before, const Coordination::Stat & before, Coordination::Error error_after, const Coordination::Stat & after)
{
    if (error_before != error_after)
        return false;
    return error_before != Coordination::Error::ZOK || (before.czxid == after.czxid && before.cversion == after.cversion);
}

KeeperPathState readKeeperPathState(const zkutil::ZooKeeperPtr & zookeeper, const String & path, KeeperPathKind kind)
{
    KeeperPathState state;

    /// The parts of the path above it. The root of Keeper is not the path of an object.
    /// Every part is a copy of the beginning of the path. Their total length is limited, and no part is empty,
    /// see `checkShapeOfKeeperPath`.
    VectorWithMemoryTracking<String> ancestors;
    for (auto parent = Coordination::parentNodePath(path); parent != "/"; parent = Coordination::parentNodePath(parent))
        ancestors.emplace_back(parent);

    /// So that a path that another session has created before is seen here.
    zookeeper->sync(path);

    /// The root node of a table created by a version that does not write anything to it is known by the nodes inside it:
    /// `metadata` with the definition of the table, and `replicas` of a replicated table or `data` of a `KeeperMap` table.
    /// The root node of a `Replicated` database has its mark, and the one of a database of a version that does not write
    /// the mark is known by `replicas`, `counter` and `max_log_ptr` with a number, see `isValueOfMaxLogPtr`.
    VectorWithMemoryTracking<String> value_paths = ancestors;
    value_paths.push_back(path);
    const size_t first_metadata_of_ancestor = value_paths.size();
    for (const auto & ancestor : ancestors)
        value_paths.push_back(zkutil::joinZooKeeperPath(ancestor, "metadata"));
    const size_t first_max_log_ptr_of_ancestor = value_paths.size();
    for (const auto & ancestor : ancestors)
        value_paths.push_back(zkutil::joinZooKeeperPath(ancestor, "max_log_ptr"));
    const size_t max_log_ptr_of_path = value_paths.size();
    value_paths.push_back(zkutil::joinZooKeeperPath(path, "max_log_ptr"));
    auto values = zookeeper->tryGet(value_paths.begin(), value_paths.end());

    static constexpr std::array ancestor_markers{"replicas", "data", "counter"};
    static constexpr std::array path_markers{"replicas", "dropped", "metadata", "metadata/dropped", "counter"};

    VectorWithMemoryTracking<String> marker_paths;
    marker_paths.reserve(ancestors.size() * ancestor_markers.size() + path_markers.size() + 2);
    for (const auto & ancestor : ancestors)
        for (const auto * marker : ancestor_markers)
            marker_paths.push_back(zkutil::joinZooKeeperPath(ancestor, marker));
    const size_t first_marker_of_path = marker_paths.size();
    for (const auto * marker : path_markers)
        marker_paths.push_back(zkutil::joinZooKeeperPath(path, marker));

    /// The nodes are read with two requests, and with a request for every node if Keeper has no `MultiRead`, while the object
    /// of the path can be created or dropped. What is read tells the state of the path only if the nodes inside the path
    /// did not change in between. So the path and its `metadata` are looked at once more after everything else:
    /// the requests of a session are processed in their order.
    const size_t metadata_guard = marker_paths.size();
    marker_paths.push_back(zkutil::joinZooKeeperPath(path, "metadata"));
    const size_t path_guard = marker_paths.size();
    marker_paths.push_back(path);

    auto markers = zookeeper->exists(marker_paths.begin(), marker_paths.end());

    for (size_t i = 0; i < value_paths.size(); ++i)
        throwIfNeitherReadNorAbsent(values[i].error, value_paths[i]);
    for (size_t i = 0; i < marker_paths.size(); ++i)
        throwIfNeitherReadNorAbsent(markers[i].error, marker_paths[i]);

    const auto & path_response = values[ancestors.size()];
    const auto & metadata_response = markers[first_marker_of_path + 2];
    if (!isSameNodeWithSameChildren(path_response.error, path_response.stat, markers[path_guard].error, markers[path_guard].stat)
        || !isSameNodeWithSameChildren(
            metadata_response.error, metadata_response.stat, markers[metadata_guard].error, markers[metadata_guard].stat))
    {
        state.is_changing = true;
        return state;
    }

    auto has_marker = [&](size_t index) { return markers[index].error == Coordination::Error::ZOK; };
    auto has_max_log_ptr = [&](size_t index)
    {
        return values[index].error == Coordination::Error::ZOK && isValueOfMaxLogPtr(values[index].data);
    };

    for (size_t i = 0; i < ancestors.size(); ++i)
    {
        const auto & response = values[i];
        if (response.error != Coordination::Error::ZOK)
            continue;

        const auto & metadata = values[first_metadata_of_ancestor + i];
        const size_t first_marker = i * ancestor_markers.size();
        const bool has_replicas = has_marker(first_marker);
        const bool has_data = has_marker(first_marker + 1);
        const bool has_counter = has_marker(first_marker + 2);

        const bool is_table_without_name
            = metadata.error == Coordination::Error::ZOK && isValueOfTableMetadata(metadata.data) && (has_replicas || has_data);
        const bool is_database_without_mark = has_replicas && has_counter && has_max_log_ptr(first_max_log_ptr_of_ancestor + i);
        const bool is_object_root = isValueOfObjectRoot(response.data) || is_table_without_name || is_database_without_mark;

        if (is_object_root)
        {
            state.enclosing_object_path = ancestors[i];
            return state;
        }

        /// A node `metadata` that is a part of the path itself is created by the request that creates the object,
        /// if it does not exist.
        const auto & metadata_path = value_paths[first_metadata_of_ancestor + i];
        const bool is_part_of_path
            = path.starts_with(metadata_path) && (path.size() == metadata_path.size() || path[metadata_path.size()] == '/');
        if (metadata.error != Coordination::Error::ZOK && !is_part_of_path)
            state.absent_metadata_of_ancestors.push_back(metadata_path);
    }

    /// The parts are listed from the path up.
    for (size_t i = ancestors.size(); i > 0; --i)
        if (values[i - 1].error != Coordination::Error::ZOK)
            state.absent_ancestors.push_back(ancestors[i - 1]);

    if (path_response.error != Coordination::Error::ZOK)
        return state;

    state.exists = true;
    state.value = path_response.data;
    state.num_children = path_response.stat.numChildren;
    state.czxid = path_response.stat.czxid;
    if (metadata_response.error == Coordination::Error::ZOK)
        state.metadata_czxid = metadata_response.stat.czxid;

    state.has_replicas = has_marker(first_marker_of_path);
    state.has_dropped = has_marker(first_marker_of_path + 1);
    state.has_metadata = has_marker(first_marker_of_path + 2);
    state.has_metadata_dropped = has_marker(first_marker_of_path + 3);
    state.has_counter = has_marker(first_marker_of_path + 4);
    state.has_max_log_ptr = has_max_log_ptr(max_log_ptr_of_path);

    if (kind == KeeperPathKind::ReplicatedDatabase)
    {
        zookeeper->tryGet(DatabaseReplicated::getDatabaseNameNodePath(path), state.database_name);
    }
    else if (kind == KeeperPathKind::ReplicatedTable && state.has_replicas)
    {
        const String replicas_path = zkutil::joinZooKeeperPath(path, "replicas");

        Strings replicas;
        zookeeper->tryGetChildren(replicas_path, replicas);

        /// The address of every replica and the node with the name of its table, by one request.
        std::vector<String> node_paths;
        node_paths.reserve(replicas.size() * 2);
        for (const auto & replica : replicas)
        {
            const String replica_path = zkutil::joinZooKeeperPath(replicas_path, replica);
            node_paths.push_back(zkutil::joinZooKeeperPath(replica_path, "host"));
            node_paths.push_back(StorageReplicatedMergeTree::getNameNodePath(replica_path));
        }

        auto nodes = zookeeper->tryGet(node_paths);
        for (size_t i = 0; i < replicas.size(); ++i)
        {
            const auto & host = nodes[i * 2];
            const auto & name = nodes[i * 2 + 1];
            throwIfNeitherReadNorAbsent(host.error, node_paths[i * 2]);
            throwIfNeitherReadNorAbsent(name.error, node_paths[i * 2 + 1]);

            /// A replica removes its address first when it is dropped, so what is left of it is not a table.
            if (host.error != Coordination::Error::ZOK)
                continue;

            if (name.error == Coordination::Error::ZOK)
            {
                /// The node is created along with the replica, and the table keeps it current.
                /// A table that is being renamed has no name in it.
                const auto table_name = tryParseOwner(name.data);
                if (table_name && table_name->kind == KeeperPathKind::ReplicatedTable)
                    state.user_table_names.push_back(table_name->name);
                continue;
            }

            /// A replica of a version that does not keep the name in a node of its own. Its address has the name
            /// of the table, as it was when the replica was activated the last time. The address of a replica
            /// that has not been activated yet is empty.
            if (host.data.empty())
                continue;

            ReplicatedMergeTreeAddress address(host.data);
            if (!address.table.empty())
                state.user_table_names.push_back(QualifiedTableName{.database = address.database, .table = address.table});
        }
    }
    else if (kind == KeeperPathKind::KeeperMapTable && state.has_metadata && !state.has_metadata_dropped)
    {
        const String tables_path = zkutil::joinZooKeeperPath(path, "metadata", "tables");

        Strings tables;
        zookeeper->tryGetChildren(tables_path, tables);

        std::vector<String> table_paths;
        table_paths.reserve(tables.size());
        for (const auto & table : tables)
            table_paths.push_back(zkutil::joinZooKeeperPath(tables_path, table));

        /// The node of a table created by a version that does not write the name there is empty.
        auto table_values = zookeeper->tryGet(table_paths);
        for (size_t i = 0; i < table_paths.size(); ++i)
        {
            const auto & table_value = table_values[i];
            throwIfNeitherReadNorAbsent(table_value.error, table_paths[i]);
            if (table_value.error != Coordination::Error::ZOK)
                continue;

            const auto table_name = tryParseOwner(table_value.data);
            if (table_name && table_name->kind == KeeperPathKind::KeeperMapTable)
                state.user_table_names.push_back(table_name->name);
        }
    }

    /// The names are read after the nodes of the path, so the path is looked at for the last time.
    Coordination::Stat stat_after_names;
    const auto error_after_names
        = zookeeper->exists(path, &stat_after_names) ? Coordination::Error::ZOK : Coordination::Error::ZNONODE;
    if (!isSameNodeWithSameChildren(path_response.error, path_response.stat, error_after_names, stat_after_names))
        state.is_changing = true;

    return state;
}

/// The check reads every part of the path above it, and every part is the beginning of the path. So the names of
/// the nodes to read take as much memory as these parts have in total, which is quadratic in the depth of the path:
/// 100 000 parts of two bytes are 10 GB. The request that creates an object has the names of these nodes as well.
/// It is far above what the path of an object has: a path of 10 parts of 40 bytes has 2 KB of it.
constexpr size_t max_total_length_of_parts_above_keeper_path = 64 * 1024;

void checkShapeOfKeeperPath(const String & path, const String & object)
{
    /// Keeper has no node with an empty name, so nothing can be created at such a path or inside it.
    if (path.contains("//") || path.ends_with('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use the path {} in Keeper for {}: it has an empty part", path, object);

    size_t num_parts = 0;
    size_t total_length = 0;
    for (size_t pos = path.find('/', 1); pos != String::npos; pos = path.find('/', pos + 1))
    {
        ++num_parts;
        total_length += pos;
    }

    if (total_length > max_total_length_of_parts_above_keeper_path)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot use a path of {} bytes with {} parts above it in Keeper for {}: the path is too deep. "
            "What uses a path is found out by reading every part above it, and these parts have {} bytes in total, "
            "which is more than {}",
            path.size(), num_parts, object, total_length, max_total_length_of_parts_above_keeper_path);
}

String getObjectDescription(KeeperPathKind kind, const String & database_name, const String & table_name)
{
    if (kind == KeeperPathKind::ReplicatedDatabase)
        return "database " + backQuoteIfNeed(database_name);
    return "table " + backQuoteIfNeed(database_name) + "." + backQuoteIfNeed(table_name);
}

const char * getKindDescription(KeeperPathKind kind)
{
    switch (kind)
    {
        case KeeperPathKind::ReplicatedTable: return "a replicated table";
        case KeeperPathKind::ReplicatedDatabase: return "a Replicated database";
        case KeeperPathKind::KeeperMapTable: return "a KeeperMap table";
    }
}

/// Finds the names of the objects that use the path. Returns false if nothing uses it, so that there is nothing to check.
/// Throws if the path cannot be the path of the object whatever the grants are.
/// Sets `has_leftovers_of_dropped_table` if the path has what is left of a dropped table, see `checkAccessToKeeperPath`.
bool findOwnersOfKeeperPath(
    const KeeperPathState & state,
    const String & path,
    const String & object,
    KeeperPathKind kind,
    VectorWithMemoryTracking<QualifiedTableName> & owners,
    bool & has_leftovers_of_dropped_table)
{
    if (!state.enclosing_object_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot use the path {} in Keeper for {}: its part {} is the path of another object, "
            "and the path of an object cannot be inside the path of another one",
            path, object, state.enclosing_object_path);

    if (!state.exists)
        return false;

    auto throw_is_another_kind = [&]
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot use the path {} in Keeper for {}: it is the path of an object of another kind", path, object);
    };

    auto throw_is_not_empty = [&]
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot use the path {} in Keeper for {}: the node exists, it is not the path of {}, and it has other nodes inside",
            path, object, getKindDescription(kind));
    };

    const auto recorded_owner = tryParseOwner(state.value);
    const bool is_database_root = DatabaseReplicated::isRootNodeValue(state.value);

    /// An object created by a version that does not write anything to the root node is known by the nodes inside it,
    /// whatever kind of object the path is asked for. A `Replicated` database has `replicas`, `counter` and `max_log_ptr`
    /// with a number. A replicated table has `replicas` and not the other two. A `KeeperMap` table has no `replicas`.
    const bool has_nodes_of_database = state.has_replicas && state.has_counter && state.has_max_log_ptr;
    const bool is_database = is_database_root || (!recorded_owner && has_nodes_of_database);

    switch (kind)
    {
        case KeeperPathKind::ReplicatedTable:
        {
            if (is_database || (recorded_owner && recorded_owner->kind != kind))
                throw_is_another_kind();

            /// A table has `replicas`. Without it there is no table: the node is empty,
            /// or it has what is left of a dropped table, which the creation removes.
            if (!state.has_replicas)
            {
                if (state.num_children == 0)
                    return false;
                if (state.has_dropped)
                {
                    has_leftovers_of_dropped_table = true;
                    return true;
                }
                throw_is_not_empty();
            }

            /// The replicas tell the names of their tables themselves, and these are the names that the users
            /// know the tables by now: every replica has the name from the request that creates it, and keeps it current.
            /// So the record in the root node is not a name to check: it is not updated, and the table that has created
            /// the path could be renamed or dropped since then. A table whose replica has taken its name out of Keeper
            /// has no name there until the replica writes the one that the table has, and nothing tells the name
            /// of a table whose replicas have no nodes in Keeper anymore.
            owners.insert(owners.end(), state.user_table_names.begin(), state.user_table_names.end());
            break;
        }
        case KeeperPathKind::KeeperMapTable:
        {
            /// A `KeeperMap` table has no `replicas`: a path with it and without the name of a `KeeperMap` table
            /// is the path of a replicated table.
            if (is_database || (recorded_owner && recorded_owner->kind != kind) || (!recorded_owner && state.has_replicas))
                throw_is_another_kind();

            if (!state.has_metadata)
            {
                if (state.num_children == 0)
                    return false;
                throw_is_not_empty();
            }

            /// What is left of a dropped table, which the creation removes.
            if (state.has_metadata_dropped)
            {
                has_leftovers_of_dropped_table = true;
                return true;
            }

            /// Every table writes the name that the users know it by when it registers itself at the path, and keeps it
            /// current. So the record in the root node is not a name to check: the table that has created the path
            /// could be renamed or dropped since then, while the tables of a version that does not write the names remain.
            owners.insert(owners.end(), state.user_table_names.begin(), state.user_table_names.end());
            break;
        }
        case KeeperPathKind::ReplicatedDatabase:
        {
            if (recorded_owner)
                throw_is_another_kind();

            if (!is_database)
            {
                if (state.num_children == 0)
                    return false;
                throw_is_not_empty();
            }

            if (!state.database_name.empty())
                owners.push_back(QualifiedTableName{.database = state.database_name, .table = {}});
            break;
        }
    }

    return true;
}

}

namespace
{

/// Only a table that is loaded can write its name to Keeper.
void loadTableThatKeepsNameInKeeper(const StoragePtr & table)
{
    const auto * stand_in = dynamic_cast<const StorageTableProxy *>(table.get());
    if (!stand_in)
        return;

    /// The engine is taken from the definition: the table is loaded only if it is what this function is for.
    const String & engine_name = stand_in->getEngineNameOfDefinition();
    if (engine_name == "KeeperMap" || (engine_name.starts_with("Replicated") && engine_name.ends_with("MergeTree")))
        stand_in->getNested();
}

/// The table writes the name that it has to Keeper: the new one after a rename, or the one that it had if it is not renamed.
/// Does not throw: the table repeats a write that has failed.
void writeNameOfTableToKeeper(const StoragePtr & table, bool is_renamed)
{
    try
    {
        if (auto replicated_table = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip))
            replicated_table->updateNameInKeeper(is_renamed);
        else if (auto keeper_map_table = castStorage<StorageKeeperMap>(table, DeferredTable::Skip))
            keeper_map_table->updateNameInKeeper(is_renamed);
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("KeeperPathOwner"), "Cannot update the name of a table in Keeper");
    }
}

}

NamesOfRenamedTablesInKeeper::NamesOfRenamedTablesInKeeper(ContextPtr context_)
    : context(std::move(context_))
{
}

NamesOfRenamedTablesInKeeper::~NamesOfRenamedTablesInKeeper()
{
    if (is_published)
        return;

    for (const auto & table : tables)
        writeNameOfTableToKeeper(table, /* is_renamed= */ false);
}

void NamesOfRenamedTablesInKeeper::withdraw(const StoragePtr & table)
{
    loadTableThatKeepsNameInKeeper(table);

    auto replicated_table = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip);
    auto keeper_map_table = castStorage<StorageKeeperMap>(table, DeferredTable::Skip);
    if (!replicated_table && !keeper_map_table)
        return;

    /// Before the name is taken out: if the query fails after that, the destructor lets the table write the name back.
    tables.push_back(table);

    if (!context->getAccessControl().doesKeeperPathOfAnotherObjectRequireAlterGrant())
        return;

    fiu_do_on(FailPoints::keeper_path_fail_to_withdraw_table_name,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before the name of a table is taken out of Keeper");
    });

    auto component_guard = Coordination::setCurrentComponent("NamesOfRenamedTablesInKeeper::withdraw");

    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesControl retries_ctl{
        "NamesOfRenamedTablesInKeeper::withdraw",
        getLogger("KeeperPathOwner"),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            context->getProcessListElement()}};

    retries_ctl.retryLoop([&]
    {
        if (replicated_table)
            replicated_table->withdrawNameInKeeper();
        else
            keeper_map_table->withdrawNameInKeeper();
    });
}

void NamesOfRenamedTablesInKeeper::publish()
{
    is_published = true;
    for (const auto & table : tables)
        writeNameOfTableToKeeper(table, /* is_renamed= */ true);
}

String formatKeeperPathOwner(KeeperPathKind kind, const String & database_name, const String & table_name)
{
    WriteBufferFromOwnString out;
    out << getOwnerTag(kind) << '\n'
        << "database: " << escape << database_name << '\n'
        << "table: " << escape << table_name << '\n';
    return out.str();
}

void addKeeperPathConditions(
    Coordination::Requests & requests, const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathConditions & conditions)
{
    if (!conditions.is_checked)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A path in Keeper that is not checked has no conditions to add");

    for (const auto & node : conditions.nodes_to_create)
        requests.push_back(zkutil::makeCreateRequest(node, "", zkutil::CreateMode::Persistent));

    for (const auto & node : conditions.nodes_that_must_be_absent)
        zkutil::addCheckNotExistsRequest(requests, *zookeeper, node);
}

size_t addKeeperPathObjectChecks(
    Coordination::Requests & requests, const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object)
{
    if (!requests.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The checks of the object at a path in Keeper are the first requests of a transaction");

    if (!object.needsVerification())
        return 0;

    if (!zookeeper->isFeatureEnabled(KeeperFeatureFlag::CHECK_STAT))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot use the path {} in Keeper: an object uses this path, and the query has to make sure by the request "
            "that writes to the path that the object is still the one that the query was checked for. "
            "For that Keeper has to compare the transaction that has created a node (the feature flag `check_stat` "
            "of ClickHouse Keeper, enabled by default), and this Keeper does not do it. "
            "A user who may use the path of every object (the grant ALTER TABLE ON *.* for a table "
            "and ALTER DATABASE ON *.* for a database) does not need it", object.path);

    /// A node that was absent when the path was checked has no `czxid` to compare, so it has to be absent.
    /// Nothing is inside a root node that is absent.
    auto add_check = [&](const String & node_path, Int64 czxid)
    {
        if (czxid)
            requests.push_back(zkutil::makeCheckRequest(node_path, /* version= */ -1, /* not_exists= */ false, Coordination::Stat{
                .czxid = czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = -1,
                .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
        else
            zkutil::addCheckNotExistsRequest(requests, *zookeeper, node_path);
    };

    add_check(object.path, object.root_czxid);
    if (object.root_czxid)
        add_check(zkutil::joinZooKeeperPath(object.path, "metadata"), object.metadata_czxid);

    return requests.size();
}

bool isKeeperPathObjectCheckFailed(Coordination::Error code, const Coordination::Responses & responses, size_t num_checks)
{
    return num_checks && code != Coordination::Error::ZOK && Coordination::isUserError(code)
        && zkutil::getFailedOpIndex(code, responses) < num_checks;
}

bool isSameObjectAtKeeperPath(const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object)
{
    if (!object.needsVerification())
        return true;

    auto component_guard = Coordination::setCurrentComponent("isSameObjectAtKeeperPath");

    /// So that what another session has done to the path before is seen here.
    zookeeper->sync(object.path);

    const std::array<String, 2> node_paths{object.path, zkutil::joinZooKeeperPath(object.path, "metadata")};
    auto nodes = zookeeper->exists(node_paths.begin(), node_paths.end());
    for (size_t i = 0; i < node_paths.size(); ++i)
        throwIfNeitherReadNorAbsent(nodes[i].error, node_paths[i]);

    auto czxid = [&](size_t index) { return nodes[index].error == Coordination::Error::ZOK ? nodes[index].stat.czxid : 0; };
    return czxid(0) == object.root_czxid && czxid(1) == object.metadata_czxid;
}

void throwObjectAtKeeperPathIsReplaced(const KeeperPathObject & object)
{
    throw Exception(ErrorCodes::UNFINISHED,
        "What uses the path {} in Keeper is not what used it when the query was checked: an object has been dropped "
        "or created there since then. So the query is not allowed to use what is at this path now, "
        "and nothing of the query is left there. The query can be repeated", object.path);
}

void throwIfObjectAtKeeperPathIsReplaced(const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object)
{
    if (!isSameObjectAtKeeperPath(zookeeper, object))
        throwObjectAtKeeperPathIsReplaced(object);
}

KeeperPathConditions checkAccessToKeeperPath(
    const ContextPtr & context,
    const String & zookeeper_name,
    const String & path_,
    KeeperPathKind kind,
    const String & database_name,
    const String & table_name)
{
    if (!context->getAccessControl().doesKeeperPathOfAnotherObjectRequireAlterGrant())
        return {};

    /// An object that needs Keeper cannot be defined without it, and the definition tells it by itself.
    if (zookeeper_name == zkutil::DEFAULT_ZOOKEEPER_NAME && !context->hasZooKeeper())
        return {};

    /// The root of Keeper has nothing above it and is not recorded as the path of an object.
    const String path = zkutil::normalizeZooKeeperPath(path_, /* check_starts_with_slash= */ false);
    if (path.empty())
        return {};

    const String object = getObjectDescription(kind, database_name, table_name);

    /// Before the names of the nodes to read are made of the path.
    checkShapeOfKeeperPath(path, object);

    auto component_guard = Coordination::setCurrentComponent("checkAccessToKeeperPath");

    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesControl retries_ctl{
        "checkAccessToKeeperPath",
        getLogger("KeeperPathOwner"),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            context->getProcessListElement()}};

    KeeperPathState state;
    retries_ctl.retryLoop([&]
    {
        try
        {
            state = readKeeperPathState(context->getDefaultOrAuxiliaryZooKeeper(zookeeper_name), path, kind);

            /// An object is being created or dropped there right now. The path is read again, as after a failure of Keeper.
            if (state.is_changing)
                retries_ctl.setUserError(Exception(ErrorCodes::UNFINISHED,
                    "Cannot find out what uses the path {} in Keeper: its nodes were changing while they were read", path));
        }
        catch (const Coordination::Exception & e)
        {
            /// A node that another identity of Keeper has created with its access control list cannot be read here.
            /// There is nothing to retry: something uses the path, and what it is cannot be found out.
            if (e.code != Coordination::Error::ZNOAUTH)
                throw;
            state = {};
            state.is_unreadable = true;
        }
    });

    /// What the request that creates the first object at the path makes sure of. A path that cannot be read has no conditions:
    /// nothing is known about it, and the object is created as it is without the check.
    KeeperPathConditions conditions{
        .is_checked = !state.is_unreadable,
        .object = {},
        .nodes_to_create = std::move(state.absent_ancestors),
        .nodes_that_must_be_absent = std::move(state.absent_metadata_of_ancestors)};

    const bool is_database = kind == KeeperPathKind::ReplicatedDatabase;

    /// A query that may use the path of every object does not depend on what uses the path,
    /// so it has nothing to make sure of when it uses it. Every other query is allowed by what the path has now.
    const bool may_use_path_of_every_object = context->getUserID()
        && (is_database ? context->getAccess()->isGranted(AccessType::ALTER_DATABASE)
                        : context->getAccess()->isGranted(AccessType::ALTER_TABLE));

    if (!state.is_unreadable && !may_use_path_of_every_object)
        conditions.object = KeeperPathObject{.path = path, .root_czxid = state.czxid, .metadata_czxid = state.metadata_czxid};

    /// The names of the objects that use the path.
    VectorWithMemoryTracking<QualifiedTableName> owners;
    bool has_leftovers_of_dropped_table = false;

    if (!state.is_unreadable && !findOwnersOfKeeperPath(state, path, object, kind, owners, has_leftovers_of_dropped_table))
        return conditions;

    /// One more replica of the same object.
    if (std::ranges::find(owners, QualifiedTableName{.database = database_name, .table = table_name}) != owners.end())
        return conditions;

    /// The hosts of an `ON CLUSTER` query execute it without the user, unless they are told to use the user of the initiator.
    if (!context->getUserID())
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use the path {} in Keeper for {}: an object with another name uses this path. "
            "The query is executed here without the user who has submitted it, as the hosts of an ON CLUSTER query do, "
            "so the grants of the user cannot be checked. Run the query on this host itself. "
            "Alternatively, let every host execute the query as the initiating user. For that, enable the server setting "
            "distributed_ddl_use_initial_user_and_roles on every host, and set distributed_ddl_entry_format_version to at least {}",
            path, object, DDLLogEntry::INITIATOR_USER_VERSION);

    const auto access = context->getAccess();

    /// Nothing is known about a path that cannot be read: neither what uses it, nor whether it is inside the path
    /// of another object, nor of what kind that object is. So it is not refused for being inside another object
    /// or for being the path of another kind, as a path that can be read is, and the grants on every object
    /// of both kinds are required instead.
    if (state.is_unreadable)
    {
        if (access->isGranted(AccessType::ALTER_TABLE) && access->isGranted(AccessType::ALTER_DATABASE))
            return conditions;

        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use the path {} in Keeper for {}: the nodes of this path or above it cannot be read with the identity "
            "that this server has in Keeper, so what uses the path, or the path of which object it is inside, is not known. "
            "So the grants ALTER TABLE ON *.* and ALTER DATABASE ON *.* are required",
            path, object);
    }

    /// The creation of a table removes what is left of a dropped table at its path, with everything inside the path.
    /// The nodes inside are not read: there can be many of them. The node `dropped` (or `metadata/dropped`) does not tell
    /// that nothing else is there, because whoever defines an object creates the nodes above its path, with any names:
    /// the paths of other objects can be inside, and they would be removed along with the leftovers.
    if (has_leftovers_of_dropped_table)
    {
        if (access->isGranted(AccessType::ALTER_TABLE))
            return conditions;

        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use the path {} in Keeper for {}: it has what is left of a dropped table, and the creation of the table "
            "removes everything inside the path. Whether there is anything else inside, such as the paths of other objects, "
            "is not known. So the grant ALTER TABLE ON *.* is required",
            path, object);
    }

    if (owners.empty())
    {
        if (is_database ? access->isGranted(AccessType::ALTER_DATABASE) : access->isGranted(AccessType::ALTER_TABLE))
            return conditions;

        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use the path {} in Keeper for {}: an object uses this path, and its name is not recorded there: "
            "a version that does not record it has created the path, or the object is being renamed and has not written "
            "the name that it has yet. So the grant {} ON *.* is required",
            path, object, is_database ? "ALTER DATABASE" : "ALTER TABLE");
    }

    for (const auto & owner : owners)
    {
        if (is_database ? access->isGranted(AccessType::ALTER_DATABASE, owner.database)
                        : access->isGranted(AccessType::ALTER_TABLE, owner.database, owner.table))
            return conditions;
    }

    throw Exception(ErrorCodes::ACCESS_DENIED,
        "Cannot use the path {} in Keeper for {}: another {} uses this path, and the grant {} on it is required",
        path, object, is_database ? "database" : "table", is_database ? "ALTER DATABASE" : "ALTER TABLE");
}

void checkAccessToKeeperPathOfEveryReplica(
    const ContextPtr & context, const String & path, const String & database_name, const String & table_name)
{
    if (!context->getAccessControl().doesKeeperPathOfAnotherObjectRequireAlterGrant())
        return;

    if (context->getAccess()->isGranted(AccessType::ALTER_TABLE))
        return;

    throw Exception(ErrorCodes::ACCESS_DENIED,
        "Cannot use the path {} in Keeper for {}: the path has macros that the other replicas of the Replicated database "
        "expand by themselves when they create the table, so the path can be the one of another object there, "
        "and it is checked only on this replica. So the grant ALTER TABLE ON *.* is required. "
        "Use a path that is the same on every replica, or the default path",
        path, getObjectDescription(KeeperPathKind::ReplicatedTable, database_name, table_name));
}

}
