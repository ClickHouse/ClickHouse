#pragma once

#include <Access/Common/AccessRightsElement.h>
#include <QueryPipeline/BlockIO.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

#include <functional>


namespace zkutil
{
    class ZooKeeper;
}

namespace DB
{

struct DDLLogEntry;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;

/// Returns true if provided ALTER type can be executed ON CLUSTER
bool isSupportedAlterTypeForOnClusterDDLQuery(int type);

/// A partition value is evaluated where the partition command is executed. A host that does not execute a query with
/// `ON CLUSTER` as the initiating user would evaluate it with full access, e.g. a scalar subquery reading a table the user
/// cannot read, so only a value that needs no privilege to evaluate is allowed then. Throws for another one.
void rejectPartitionValuesWithoutInitiatorUser(const IAST & ast);

/// The other replicas of a `Replicated` database execute a query without the user, so they would evaluate a partition value
/// that is not a literal with full access, e.g. a scalar subquery reading a table the user cannot read, and each of them
/// might choose another partition. So such a value is evaluated before the query is replicated, as the user, and replaced
/// with the ID of the partition in `table`. A table without partition IDs allows only a literal. Throws for another value.
void replacePartitionValuesWithIDs(IAST & ast, const StoragePtr & table, const ContextPtr & context);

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
    /// `distributed_ddl_use_initial_user_and_roles` is enabled and `distributed_ddl_entry_format_version` carries
    /// the initiator's user: the workers then run the query as that user and roles and repeat the check against
    /// their own objects.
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
