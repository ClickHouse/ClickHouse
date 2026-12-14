#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <functional>

namespace DB
{

/// A replicated table, a `Replicated` database and a `KeeperMap` table keep their state under a path in Keeper, and every
/// object that is defined with this path works with the same state: it is one more replica of the table or of the database.
/// So whoever may define an object with the path of another object may read and change that object.
///
/// The object that creates the path records its name there. A table writes it to the value of the root node. The root
/// node of a `Replicated` database holds its mark, so the name of the database is in the node `first_replica_database_name`.
/// The name of a table is the one that the users know it by, see `KeeperPathClaim`.
/// A replicated table is also known by the names that its replicas keep in their `host` nodes: these are the only names
/// of a table created by a version that does not write the name to the root node.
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
    /// name and rename it afterwards. Empty means the current name of the table.
    String table_name;

    /// Checks the access of the query to the path, for a table that finds out that the path is in use already.
    /// Empty means that the definition is not checked: it is loaded, or replayed.
    std::function<void()> check_access_to_existing_table;
};

/// The value of the root node of a replicated table or of a `KeeperMap` table: the name of the table that creates the node.
String formatKeeperPathOwner(KeeperPathKind kind, const String & database_name, const String & table_name);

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
