#pragma once

#include <Common/SQLClusters/SQLClusterMetadataStorage.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTSQLClusterQuery.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <mutex>
#include <unordered_set>


namespace DB
{

class SQLClusterFactory
{
public:
    static SQLClusterFactory & instance();

    void shutdown();

    void loadIfNot();

    bool usesReplicatedStorage();

    /// Whether replicated (Keeper) metadata stores a cluster with this name. The local cluster map lags behind it
    /// until the background watcher reloads, so name-ownership checks read the authoritative metadata.
    /// Always false for local metadata storage and before loading or after shutdown.
    bool existsInReplicatedStorage(const String & cluster_name);

    void createFromSQL(const ASTCreateSQLClusterQuery & query);
    void alterFromSQL(const ASTAlterSQLClusterQuery & query);
    void dropFromSQL(const ASTDropSQLClusterQuery & query);
    static ClusterPtr rematerialize(const Cluster & cluster, ContextPtr context);


private:
    SQLClusterFactory() = default;

    static ClusterPtr materializeCluster(
        const ASTCreateSQLClusterQuery & query,
        ContextPtr context,
        String create_statement);

    void loadIfNotImpl(std::lock_guard<std::mutex> & lock);
    void reloadFromStorage();
    /// Removes a SQL cluster from `Context` if it was loaded locally but is already gone from the metadata storage.
    void removeStaleLocalCluster(const String & cluster_name);
    void updateFunc();
    bool hasSkippedClusterWithFreeName() const;
    /// Loads the stored SQL clusters that were skipped because a cluster of another source had the same name,
    /// if that cluster is gone. Called periodically by the background sync of the replicated metadata storage,
    /// not by the configuration reload: that would wait for a `CREATE CLUSTER` holding `mutex` while it writes
    /// to Keeper. With the local metadata storage a name is skipped only on startup, and the next startup retries.
    void reloadSkippedClusters();

    mutable std::mutex mutex;
    std::unique_ptr<SQLClusterMetadataStorage> metadata_storage;
    /// Names of SQL clusters currently applied to `Context`, used only to drop removed clusters from it.
    std::unordered_set<String> stored_cluster_names;
    /// Names of stored SQL clusters that the last reload did not load, because another source owns the name.
    /// They are retried when that owner is gone (see `reloadSkippedClusters`).
    std::unordered_set<String> skipped_cluster_names;
    bool loaded = false;
    std::atomic<bool> shutdown_called = false;
    BackgroundSchedulePoolTaskHolder update_task;
    LoggerPtr log = getLogger("SQLClusterFactory");
};

}
