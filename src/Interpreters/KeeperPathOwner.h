#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>

#include <functional>

namespace DB
{

/// A replicated table, a `Replicated` database and a `KeeperMap` table keep their state under a path in Keeper, and every
/// object that is defined with this path works with the same state: it is one more replica of the table or of the database.
/// So whoever may define an object with the path of another object may read and change that object.
///
/// So the objects that use a path keep their names there:
/// - Every table keeps the name that the users know it by in a node of its own: a replica of a replicated table
///   in its `host` node, and a `KeeperMap` table in the node that it registers itself with (`metadata/tables/<id>`).
///   The table writes the name when it is created, and updates it when it is renamed, see `updateNameOfTableInKeeper`.
///   A replica also writes it every time it is activated in a session of Keeper, and a `KeeperMap` table when it is
///   used for the first time after the server has started. These are the names of the tables that use the path.
///   A table that is created with a temporary name and renamed afterwards (see `KeeperPathClaim`) writes the name
///   that it is going to be renamed to, until it is renamed. The table is told this name by the query that creates it,
///   so a name that only looks like a temporary one is a name like any other.
/// - The table that creates the path also writes its name to the value of the root node. This record is not updated.
///   It tells what kind of object the path belongs to. It also tells the name of a replicated table until a replica
///   has written its own: a replica writes its address only when it is activated. A `KeeperMap` table writes its name
///   to its own node when it registers itself, so the record is not used as the name of such a table.
/// - The root node of a `Replicated` database holds its mark, so the name of the database is in the node
///   `first_replica_database_name`.
/// A replicated table created by a version that does not write these names is known by the `host` nodes of its replicas,
/// and a `KeeperMap` table is not known by name until a version that writes the name works with it.
/// An object of another kind created by such a version is known by the nodes that it has inside its path.
///
/// With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` a path that an object already
/// uses may be used:
/// - by an object with the same name: it is one more replica of the same object, and what a user may do with it
///   is decided by the grants on this name, which are expected to be the same on every host;
/// - by a user who has the `ALTER` grant on an object that uses the path.
/// A path inside the path of another object is refused, and so is a path that has something else inside.
/// A path whose nodes this server may not read, because another identity of Keeper has created them,
/// is a path that an object with an unknown name uses: the `ALTER` grant on everything is required for it.
///
/// The check is done before anything is read from the path or written to it, and once more by the object itself,
/// if it finds out when it creates its nodes that the object already exists: another query could create it in between.

enum class KeeperPathKind : uint8_t
{
    ReplicatedTable,
    ReplicatedDatabase,
    KeeperMapTable,
};

/// How the query that defines a table claims the path of the table in Keeper.
struct KeeperPathClaim
{
    /// The name that the users know the table by: the name to compare with the names of the objects that use the path,
    /// and to record as the name of the object that has created it. It is not always the name that the table has while
    /// it is being created: `CREATE OR REPLACE TABLE` and `CREATE TABLE ... AS SELECT` create the table with a temporary
    /// name and rename it afterwards. The table writes this name to its own node in Keeper until it is renamed.
    /// Empty means the current name of the table.
    String table_name;

    /// Checks the access of the query to the path, for a table that finds out that the path is in use already.
    /// Empty means that the definition is not checked: it is loaded, or replayed.
    std::function<void()> check_access_to_existing_table;
};

/// The name of a replicated table or of a `KeeperMap` table as it is written to the value of the root node of its path,
/// and of a `KeeperMap` table as it is written to the node that the table registers itself with.
String formatKeeperPathOwner(KeeperPathKind kind, const String & database_name, const String & table_name);

/// Lets a table that keeps its name in its path in Keeper write the name that it has now. It is called after a rename
/// of the table, without the locks of the database. It does not throw: the rename is done already. A replica
/// that could not write its name does it when it is activated in the next session of Keeper, and a `KeeperMap` table
/// when it is used the next time.
void updateNameOfTableInKeeper(const StoragePtr & table);

/// Checks that the query of `context` may use `path` of the Keeper `zookeeper_name` for the object of `kind`
/// with the name `database_name`.`table_name` (a database has no `table_name`).
/// Does nothing unless `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` is enabled.
void checkAccessToKeeperPath(
    const ContextPtr & context,
    const String & zookeeper_name,
    const String & path,
    KeeperPathKind kind,
    const String & database_name,
    const String & table_name);

}
