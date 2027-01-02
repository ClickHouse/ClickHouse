#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <base/types.h>

#include <functional>
#include <memory>

namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

/// A replicated table, a `Replicated` database and a `KeeperMap` table keep their state under a path in Keeper, and every
/// object that is defined with this path works with the same state: it is one more replica of the table or of the database.
/// So whoever may define an object with the path of another object may read and change that object.
///
/// So the objects that use a path keep their names there:
/// - Every table keeps the name that the users know it by in a node of its own: a replica of a replicated table
///   in the node `table_name` of the replica, and a `KeeperMap` table in the node that it registers itself with
///   (`metadata/tables/<id>`). The node has the name from the request that creates it: the one that creates the replica,
///   or registers the table. The table updates it when it is renamed, see `NamesOfRenamedTablesInKeeper`.
///   A replica also writes it every time it is activated in a session of Keeper, and a `KeeperMap` table when it is
///   used for the first time after the server has started. These are the names of the tables that use the path.
///   A table that is created with a temporary name and renamed afterwards (see `KeeperPathClaim`) writes the name
///   that it is going to be renamed to, until it is renamed. The table is told this name by the query that creates it,
///   so a name that only looks like a temporary one is a name like any other.
///   The address of a replica (the node `host`) has the name of the table as well, but it is not the name to check:
///   the address is written only when the replica is activated, and the version of its node tells the other parts
///   of the replication that the replica has been activated again, so a rename must not write it.
/// - The table that creates the path also writes its name to the value of the root node. This record is not updated.
///   It tells what kind of object the path belongs to, and it is not a name to check: the table could be renamed
///   or dropped since it has created the path.
/// - The root node of a `Replicated` database holds its mark, so the name of the database is in the node
///   `first_replica_database_name`. The database writes it by the request that creates its path, and keeps it current
///   through `RENAME DATABASE` the way the tables do: it takes the name out before the rename and writes the name
///   that it has after it, see `DatabaseReplicated::renameDatabase`.
/// A replica of a version that does not keep the name in a node of its own is known by the name in its address,
/// as it was when the replica was activated the last time, until this version activates the replica.
/// A `KeeperMap` table is not known by name until a version that writes the name works with it.
/// An object of another kind created by such a version is known by the nodes that it has inside its path.
/// A part of the path above it is the path of a table created by such a version if its node `metadata` has the definition
/// of a table: the nodes with the names that a table has inside are not enough, because whoever defines an object
/// creates the nodes above its path, with any names.
///
/// With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` a path that an object already
/// uses may be used:
/// - by an object with the same name: it is one more replica of the same object, and what a user may do with it
///   is decided by the grants on this name, which are expected to be the same on every host;
/// - by a user who has the `ALTER` grant on an object that uses the path.
/// A path inside the path of another object is refused, and so is a path that has something else inside.
/// A path with what is left of a dropped table requires the `ALTER TABLE` grant on everything: the creation of a table
/// removes the leftovers along with everything inside the path, and the paths of other objects can be there.
/// A path whose nodes this server may not read, because another identity of Keeper has created them,
/// is a path that an unknown object uses, or a path inside the path of an unknown object: the `ALTER TABLE` and
/// `ALTER DATABASE` grants on everything are required for it, whatever kind of object it is asked for.
///
/// The check is done before anything is read from the path or written to it, and once more by the object itself,
/// if it finds out when it creates its nodes that the object already exists: another query could create it in between.
///
/// The names are the ones that the objects have at the moment when the path is checked: they are read by one request,
/// and a name that is being changed is not in Keeper at that moment. A rename that is done after the check does not
/// undo it. The query was allowed to add a replica to the object while the object had this name, and a replica that is
/// added after the rename is what the same query leaves if it finishes before the rename: it is the same as with a query
/// that is checked before a `REVOKE`. An object with the same name cannot be created on this server while the object
/// with this name is being renamed: both queries lock the name.
///
/// Another query could also drop the object after the check and create another one at the same path. The name of that
/// object is not the one that the query was checked for. Its nodes are not the ones that were checked either: every node
/// has `czxid`, the number of the transaction that has created it, and no two nodes of a path have the same one.
/// So the check tells which nodes the object had (`KeeperPathObject`), and a query that uses the path of an object
/// that exists makes sure that the path still has them:
/// - What the query writes to the path, it writes by a request that compares `czxid` of these nodes by itself
///   (`addKeeperPathObjectChecks`). So nothing is written to another object, and there is nothing to undo.
///   ClickHouse Keeper does this comparison (the request `CheckStat`, the feature flag `check_stat`, enabled by default).
///   ZooKeeper does not: its requests compare only the version of a node, and a node that is created again has
///   the versions that the node before it could have. So with a Keeper without this feature such a query is refused.
/// - What the query reads from the path, it reads before it looks at the nodes once more (`isSameObjectAtKeeperPath`):
///   if the nodes are the same, they were there all the time in between. So a part that is fetched gets the name
///   that it can be attached by only after that, and an exception that is thrown in between does not tell
///   what another object has: it is replaced by the one of `throwObjectAtKeeperPathIsReplaced`.
/// - `MOVE PART ... TO SHARD` writes to the path of the destination in the background, after the query has finished.
///   So it requires the grant to use the path of every table.
/// - A full-syntax `ATTACH` defines a table that is expected to be at the path already. The table reads the path until it is
///   initialized, in the attach thread for a replicated table, and uses what it has read only after it has looked at the nodes
///   once more. A table that has been initialized is a table of this object, as one that a query has created.
/// A query of a user who may use the path of every object does not depend on what uses the path, and has nothing
/// to make sure of.
///
/// Another query could also create an object above the path, or nodes inside it, between the check and the creation
/// of the first object at the path. So the request that creates the object makes sure by itself that it did not happen,
/// see `KeeperPathConditions`: it is the request that fails, and nothing is written inside the path of another object.
///
/// The check reads every part of the path above it, so its work grows with the total length of these parts,
/// which is quadratic in the depth of the path. A path with too much of it is refused before anything is read,
/// and so is a path with an empty part, which is not a path of Keeper.

enum class KeeperPathKind : uint8_t
{
    ReplicatedTable,
    ReplicatedDatabase,
    KeeperMapTable,
};

/// What uses a path in Keeper, as the check of the path has found it: the nodes that an object creates
/// along with its path and removes when it is dropped, by the transactions that have created them.
struct KeeperPathObject
{
    /// Empty if the query does not depend on what uses the path: the path is not checked,
    /// or the query may use the path of every object.
    String path;

    /// `czxid` of the root node of the path and of its node `metadata`. Zero if there is no such node.
    Int64 root_czxid = 0;
    Int64 metadata_czxid = 0;

    [[nodiscard]] bool needsVerification() const { return !path.empty(); }
};

/// What the check of a path tells to the query that uses the path.
struct KeeperPathConditions
{
    /// False if the path is not checked: the setting is disabled, or the nodes of the path cannot be read.
    /// Then the object is created as it is without the setting.
    bool is_checked = false;

    /// What used the path when it was checked. A query that uses the path of an object that exists
    /// makes sure that it is still the same: by the request that writes to the path, see `addKeeperPathObjectChecks`,
    /// and after it has read from the path, see `isSameObjectAtKeeperPath`.
    KeeperPathObject object;

    /// The parts of the path above it that did not exist when the path was checked, from the top.
    /// The request creates them, so it fails if one of them has been created since then, by whatever it was.
    VectorWithMemoryTracking<String> nodes_to_create;

    /// The node `metadata` of every part of the path above it that existed without such a node when the path was checked.
    /// An object of every kind has this node and creates it along with its path. So while these nodes are absent,
    /// no part of the path above it has become the path of an object. A node that is a part of the path itself
    /// is not here: it is created by the request.
    VectorWithMemoryTracking<String> nodes_that_must_be_absent;
};

/// Adds `conditions` to `requests`, which create the first object at a path in one transaction: the creation of the nodes
/// above the path, and the checks that the nodes are absent. So the nodes above the path are not created in advance,
/// and the transaction fails with `ZNODEEXISTS` if a node above the path, or an object there, has been created
/// after the path was checked. Then the path is checked again, which tells if something is wrong with it.
/// Only for `conditions` that are checked.
void addKeeperPathConditions(
    Coordination::Requests & requests, const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathConditions & conditions);

/// Adds the requests to `requests`, which is empty, so that the transaction fails unless what uses the path is `object`:
/// the path has the nodes with `czxid` that they had when the path was checked, and it has no node that was absent then.
/// The other requests of the transaction are added after them. So what the transaction writes is written to the object
/// that the query was checked for, or not at all: another query can drop this object after the check and create
/// another one at the same path, with another name.
///
/// Returns the number of the requests that it has added, see `isKeeperPathObjectCheckFailed`.
/// Adds nothing for an `object` that needs no verification.
/// Throws if Keeper cannot compare `czxid` in a request (it has no feature flag `check_stat`, as ZooKeeper):
/// then the query cannot make sure of what it writes to.
size_t addKeeperPathObjectChecks(
    Coordination::Requests & requests, const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object);

/// Whether the transaction with `responses` has failed because of the first `num_checks` requests,
/// which `addKeeperPathObjectChecks` has added: what uses the path is not what the query was checked for.
bool isKeeperPathObjectCheckFailed(Coordination::Error code, const Coordination::Responses & responses, size_t num_checks);

/// Whether what uses the path is what used it when the path was checked. For what a query has read from the path:
/// if the nodes are the ones that were there when the path was checked, they were there all the time in between,
/// so what the query has read is of the object that it was checked for.
///
/// True for an `object` that needs no verification.
bool isSameObjectAtKeeperPath(const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object);

[[noreturn]] void throwObjectAtKeeperPathIsReplaced(const KeeperPathObject & object);

/// Throws if what uses the path is not what used it when the path was checked. A query calls it instead of throwing
/// an exception that tells what it has read from the path, and then throws that exception.
void throwIfObjectAtKeeperPathIsReplaced(const zkutil::ZooKeeperPtr & zookeeper, const KeeperPathObject & object);

/// How the query that defines a table claims the path of the table in Keeper.
struct KeeperPathClaim
{
    /// The name that the users know the table by: the name to compare with the names of the objects that use the path,
    /// and to record as the name of the object that has created it. It is not always the name that the table has while
    /// it is being created: `CREATE OR REPLACE TABLE` and `CREATE TABLE ... AS SELECT` create the table with a temporary
    /// name and rename it afterwards. The table writes this name to its own node in Keeper until it is renamed.
    /// Empty means the current name of the table.
    String table_name;

    /// Checks the access of the query to the path. The query does it before the table is created. The table does it
    /// once more before it creates the path, to get the conditions for the request that creates it, and when it finds out
    /// that the path is in use already. Empty means that the definition is not checked: it is loaded, or replayed.
    std::function<KeeperPathConditions()> check_access;
};

/// The name of a replicated table or of a `KeeperMap` table as it is written to the value of the root node of its path,
/// and of a `KeeperMap` table as it is written to the node that the table registers itself with.
String formatKeeperPathOwner(KeeperPathKind kind, const String & database_name, const String & table_name);

/// The names in Keeper of the tables that a query renames.
///
/// A table that keeps its name in its path in Keeper is known to the check of the path by this name. A rename cannot
/// change the name of the table and the name in Keeper at once: the name in Keeper is changed by a request to Keeper,
/// which can fail. A name that the table does not have anymore must not let anyone use the path. So with
/// `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`:
/// - Before anything is renamed, the table takes its name out of Keeper (`withdraw`). If it cannot, the exception
///   is thrown, and the table is not renamed.
/// - After the rename the table writes the name that it has (`publish`). A write that has failed is repeated:
///   by a replica when it checks its session of Keeper the next time or is activated in the next one,
///   and by a `KeeperMap` table when it is used the next time.
/// - In between the table has no name in Keeper, and so the path of the table requires the grant on everything.
/// Without the setting the names are not checked, and a table only writes its name after the rename.
///
/// A table of a database with `lazy_load_tables` is not loaded until it is used, and only a table that is loaded
/// can write its name to Keeper. So such a table, if it keeps its name there, is loaded by `withdraw`, with the setting
/// or without it: otherwise the name in Keeper would be the one that the table had before, for as long as nothing uses
/// the table. If the table cannot be loaded, the exception is thrown, and the table is not renamed.
/// The tables of other engines are left as they are.
///
/// The requests to Keeper are done without the locks of the database. So `withdraw` is called before the locks
/// are taken, and the object is created before them, to be destroyed after they are released.
class NamesOfRenamedTablesInKeeper
{
public:
    explicit NamesOfRenamedTablesInKeeper(ContextPtr context_);

    /// If the tables are not renamed (`publish` is not called), they write the names that they have. Does not throw.
    ~NamesOfRenamedTablesInKeeper();

    /// For every table that is going to be renamed, before anything is renamed.
    void withdraw(const StoragePtr & table);

    /// After the rename. Does not throw: the rename is done already.
    void publish();

private:
    ContextPtr context;
    VectorWithMemoryTracking<StoragePtr> tables;
    bool is_published = false;
};

/// Checks that the query of `context` may use `path` of the Keeper `zookeeper_name` for the object of `kind`
/// with the name `database_name`.`table_name` (a database has no `table_name`).
/// Does nothing unless `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` is enabled.
/// Returns what the request that creates the first object at the path has to make sure of, and the object
/// that uses the path, for a query that uses the path of an object that exists.
KeeperPathConditions checkAccessToKeeperPath(
    const ContextPtr & context,
    const String & zookeeper_name,
    const String & path,
    KeeperPathKind kind,
    const String & database_name,
    const String & table_name);

/// Checks that the query of `context` may define the table `database_name`.`table_name` of a `Replicated` database
/// with a path in Keeper that has macros that another host can expand differently (`{shard}`, `{replica}`,
/// the macros from the configuration of the server). The other replicas create the table from the log of the database,
/// without the user, and expand the path by themselves. So there it can be the path of another object, which
/// `checkAccessToKeeperPath` on this replica does not see, and the grant `ALTER TABLE ON *.*` is required.
/// Does nothing unless `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` is enabled.
void checkAccessToKeeperPathOfEveryReplica(
    const ContextPtr & context, const String & path, const String & database_name, const String & table_name);

}
