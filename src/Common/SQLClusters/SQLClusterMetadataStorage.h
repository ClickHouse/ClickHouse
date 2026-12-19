#pragma once

#include <Parsers/ASTSQLClusterQuery.h>
#include <Interpreters/Context_fwd.h>

#include <memory>
#include <unordered_map>
#include <vector>


namespace DB
{

/// The text of the stored `CREATE CLUSTER` statement of each cluster, by the name of the cluster.
using SQLClusterCreateStatements = std::unordered_map<String, String>;

class SQLClusterMetadataStorage : private WithContext
{
public:
    static std::unique_ptr<SQLClusterMetadataStorage> create(const ContextPtr & context);

    [[nodiscard]] std::vector<String> listClusterNames() const;
    /// Read all stored CREATE CLUSTER statements as a consistent snapshot.
    /// Concurrently dropped children (Keeper `ZNONODE` between list and read) are skipped; for
    /// replicated storage the read is retried until the root version is unchanged across the child reads.
    [[nodiscard]] SQLClusterCreateStatements getAll() const;
    [[nodiscard]] bool exists(const String & cluster_name) const;
    /// The statements are parsed separately from `getAll`, so that a definition that cannot be parsed
    /// does not hide which clusters are in the snapshot.
    [[nodiscard]] ASTCreateSQLClusterQuery parseCreateQuery(const String & cluster_name, const String & create_statement) const;
    void writeCreateQuery(const String & cluster_name, const String & create_statement, bool replace);
    void remove(const String & cluster_name);
    bool removeIfExists(const String & cluster_name);

    /// Return true if storage contents changed.
    bool waitUpdate();

    /// Mark the last listed snapshot as successfully loaded (Keeper root-version watch).
    void commitReload() const;

    [[nodiscard]] bool isReplicated() const;

private:
    class ISQLClusterStorage;
    class LocalStorage;
    class LocalStorageEncrypted;
    class ZooKeeperStorage;
    class ZooKeeperStorageEncrypted;

    std::shared_ptr<ISQLClusterStorage> storage;

    SQLClusterMetadataStorage(std::shared_ptr<ISQLClusterStorage> storage_, ContextPtr context_);

    [[nodiscard]] SQLClusterCreateStatements readClusters(const std::vector<String> & cluster_names) const;
};

}
