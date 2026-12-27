#pragma once

#include <Access/Common/AccessRightsElement.h>
#include <Core/Types.h>
#include <QueryPipeline/BlockIO.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

#include <functional>
#include <optional>


namespace zkutil
{
    class ZooKeeper;
}

namespace DB
{

struct DDLLogEntry;
struct StorageID;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;

/// Expands the macros in a string. Returns nothing if it has a macro that the user cannot read with `getMacro`.
std::optional<String> tryExpandReadableMacros(const String & str, const ContextPtr & context);

/// Expands the macros in `cluster_name`, in place, and returns the cluster. Every user can refer to a cluster by any macro,
/// so the errors show the expanded name only if the user can read the macros, and the name as written otherwise.
ClusterPtr getClusterExpandingMacros(String & cluster_name, const ContextPtr & context);

/// Returns true if provided ALTER type can be executed ON CLUSTER
bool isSupportedAlterTypeForOnClusterDDLQuery(int type);

/// Throws if DDL against this database's tables does not support `ON CLUSTER`.
void checkDatabaseSupportsOnClusterDDL(const DatabasePtr & database);

/// Same, for every database the query targets, including the databases an `Alias` forwards the query to.
/// A bare table name is checked against each of `default_databases`, the databases the hosts resolve it to.
/// Following an `Alias` requires `SHOW TABLES` on its target in `context`.
void checkQueryDatabasesSupportOnClusterDDL(const ASTPtr & query_ptr, const Strings & default_databases, const ContextPtr & context);
/// A partition value is evaluated where the partition command is executed. A host that does not execute a query with
/// `ON CLUSTER` as the initiating user would evaluate it with full access, e.g. a scalar subquery reading a table the user
/// cannot read, so only a value that needs no privilege to evaluate is allowed then. Throws for another one.
void rejectPartitionValuesWithoutInitiatorUser(const IAST & ast);

/// The other replicas of a `Replicated` database execute a query without the user, and after the queries queued before it.
/// So they would evaluate a partition value with full access, e.g. a scalar subquery reading a table the user cannot read, and
/// might select another partition than the replica the query is submitted to, e.g. after a queued `EXCHANGE TABLES`, also if
/// the value were evaluated there once. So it can only be a literal. Throws for another value of the partitions of `table_id`.
void rejectPartitionValuesInReplicatedDatabase(const IAST & ast, const StorageID & table_id);

struct DDLQueryOnClusterParams
{
    /// A cluster to execute a distributed query.
    /// If not set, `executeDDLQueryOnCluster` will use `query->cluster` to determine a cluster to execute the query.
    ClusterPtr cluster;

    /// 1-bases index of a shard to execute a query on, 0 means all shards.
    size_t only_shard_num = 0;

    /// 1-bases index of a replica to execute a query on, 0 means all replicas.
    size_t only_replica_num = 0;

    /// Privileges which the current user should have to execute a query.
    AccessRightsElements access_to_check;

    /// An authorization check which must run after the standard cluster and query checks but before enqueueing.
    /// It receives each default database which the cluster can use for an unqualified target table, and whether
    /// an object missing on the initiator must be rejected. It need not be when
    /// `distributed_ddl_use_initial_user_and_roles` is enabled: the entry then carries the initiator's user, and
    /// the workers run the query as that user and roles and repeat the check against their own objects.
    std::function<void(const String & default_database, bool throw_if_unresolved)> additional_access_check;

    /// Use retries when creating nodes "query-0000000000", "query-0000000001", "query-0000000002" in ZooKeeper.
    ZooKeeperRetriesInfo retries_info;
};

/// Pushes distributed DDL query to the queue.
/// Returns DDLQueryStatusSource, which reads results of query execution on each host in the cluster.
BlockIO executeDDLQueryOnCluster(const ASTPtr & query_ptr, ContextPtr context, const DDLQueryOnClusterParams & params = {});

BlockIO getDDLOnClusterStatus(const String & node_path, const String & replicas_path, const DDLLogEntry & entry, ContextPtr context);

bool maybeRemoveOnCluster(const ASTPtr & query_ptr, ContextPtr context);

}
