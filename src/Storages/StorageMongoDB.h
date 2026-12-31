#pragma once

#include "config.h"

#if USE_MONGODB
#include <Common/Logger.h>
#include <Common/RemoteHostFilter.h>

#include <Analyzer/JoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Common/NamedCollections/NamedCollections_fwd.h>
#include <Core/MongoDB/BSON.h>
#include <Core/MongoDB/Client.h>
#include <Core/MongoDB/URI.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/SelectQueryInfo.h>

#include <memory>
#include <optional>
#include <unordered_set>

namespace DB
{

struct MongoDBConfiguration
{
    std::shared_ptr<const MongoDB::URI> uri;
    String collection;
    std::unordered_set<String> oid_fields = {"_id"};

    void checkHosts(const ContextPtr & context) const;
    void checkCollection() const;

    void checkServerCredentialsForTable(const ContextPtr & context) const;
    void checkServerCredentialsForDictionary() const;

    [[nodiscard]] bool isOidColumn(const std::string & name) const
    {
        return oid_fields.contains(name);
    }
};

/** Implements storage in the MongoDB database.
 *  Use ENGINE = MongoDB(host:port, database, collection, user, password[, options[, oid_columns]]);
 *               MongoDB(uri, collection[, oid columns]);
 *  Read only.
 *  One stream only.
 */
class StorageMongoDB final : public StorageWithCommonVirtualColumns
{
public:
    static MongoDBConfiguration getConfiguration(ASTs engine_args, ContextPtr context);
    static MongoDBConfiguration getConfigurationFromCollection(MutableNamedCollectionPtr named_collection, ContextPtr context);

    StorageMongoDB(
        const StorageID & table_id_,
        MongoDBConfiguration configuration_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment);

    std::string getName() const override { return "MongoDB"; }
    bool isRemote() const override { return true; }
    bool isExternalDatabase() const override { return true; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }

    static VirtualColumnsDescription createVirtuals();

    using StorageWithCommonVirtualColumns::read;

    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

private:
    /// Whether a filter or a sort by the column may be sent to MongoDB.
    bool isComparedByMongoDB(const ContextPtr & context, const ColumnNode & column) const;

    /// The visitors set `is_superset` when the filter may also match rows that the `WHERE` drops, so that the remote
    /// limit cannot be applied.
    std::optional<BSON::Document> visitWhereConstant(
        const ContextPtr & context,
        const ConstantNode * const_node,
        const JoinNode * join_node,
        bool & is_superset);

    std::optional<BSON::Document> visitWhereFunction(
        const ContextPtr & context,
        const FunctionNode * func,
        const JoinNode * join_node,
        bool & is_superset);

    std::optional<BSON::Document> visitWhereFunctionArguments(
        const ColumnNode * column_node,
        const ConstantNode * const_node,
        const FunctionNode * func,
        bool invert_comparison,
        bool & is_superset);

    std::optional<BSON::Document> visitWhereNode(
        const ContextPtr & context,
        const QueryTreeNodePtr & where_node,
        const JoinNode * join_node,
        bool & is_superset);

    /// Returns the filter, and fills the projection, the sort order and the limit of the options.
    BSON::Document buildMongoDBQuery(
        const ContextPtr & context,
        MongoDB::FindOptions & options,
        const SelectQueryInfo & query,
        const Block & sample_block);

    const MongoDBConfiguration configuration;
    LoggerPtr log;
};

/// The `SecretArgumentsSpec` of `mongodb` and the `MongoDB` table engine.
SecretArgumentsSpec mongoDBSecretArguments();

}
#endif
