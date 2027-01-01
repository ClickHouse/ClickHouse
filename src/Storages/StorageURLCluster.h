#pragma once

#include <Interpreters/Cluster.h>
#include <Storages/IStorageCluster.h>
#include <Storages/StorageURL.h>

namespace DB
{

class Context;

class StorageURLCluster : public IStorageCluster
{
public:
    StorageURLCluster(
        const ContextPtr & context,
        const String & cluster_name_,
        const String & uri_,
        const String & format_,
        const String & compression_method,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const StorageURL::Configuration & configuration_);

    std::string getName() const override { return "URLCluster"; }

    RemoteQueryExecutor::Extension getTaskIteratorExtension(
        const ActionsDAG::Node * predicate,
        const ActionsDAG * /* filter */,
        const ContextPtr & context,
        ClusterPtr,
        StorageMetadataPtr) const override;

private:
    void updateQueryToSendIfNeeded(
        ASTPtr & query,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context,
        const String & target_cluster_name,
        bool add_structure_and_format) override;

    String uri;
    String format_name;
    /// The constant body evaluated on the initiator. It replaces the `body(...)` argument of the query sent to the
    /// workers, which would otherwise re-evaluate the expression and could get a different value, e.g. `hostName()`.
    std::optional<String> body_literal;
    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    /// See `IStorageURLBase::event_stream_columns`. Empty if the response is not an event stream.
    NameSet event_stream_columns;
};


}

