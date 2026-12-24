#pragma once

#include <TableFunctions/ITableFunction.h>
#include <Storages/Distributed/parseRemoteFunctionArguments.h>
#include <Interpreters/Cluster.h>
#include <Parsers/StorageID.h>


namespace DB
{

/* remote ('address', db, table) - creates a temporary StorageDistributed.
 * To get the table structure, a DESC TABLE request is made to the remote server.
 * For example:
 * SELECT count() FROM remote('example01-01-1', merge, hits) - go to `example01-01-1`, in the merge database, the hits table.
 * An expression that generates a set of shards and replicas can also be specified as the host name - see below.
 * Also, there is a cluster version of the function: cluster('existing_cluster_name', 'db', 'table').
 */
class TableFunctionRemote : public ITableFunction
{
public:
    explicit TableFunctionRemote(const std::string & name_, bool secure_ = false);

    std::string getName() const override { return name; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    bool needStructureConversion() const override { return false; }

    void evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const override;

    /// Like `evaluateArgumentsOfTableDefinition`, for the definition of a table with the `Remote` (or, if `secure`,
    /// `RemoteSecure`) table engine, which takes the same arguments: `engine` is the engine of the definition.
    static void evaluateArgumentsOfRemoteEngine(ASTFunction & engine, bool secure, const ContextPtr & context);

    void checkCanBeUsedToCreateTable(const ContextPtr & context, bool is_restore_with_known_structure) const override;

    /// Checks that the user of `context` may read from `target_function`: a table function that is the target of a table
    /// defined with the `remote` table function or with the `Remote` table engine, when the table has a local shard.
    /// Throws if not.
    static void checkAccessToTargetFunction(const ASTPtr & target_function, const ContextPtr & context);

private:

    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;
    const char * getStorageEngineName() const override { return "Distributed"; }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    bool hasLocalShard() const;

    /// Throws if the target is a table on a local shard and a row policy of the user of `context` filters it.
    void throwIfRowPolicyFiltersLocalTarget(const ContextPtr & context) const;

    /// Calls `throwIfRowPolicyFiltersLocalTarget` for each function of the `remote` family in `ast`.
    static void throwIfRowPolicyFiltersLocalTargetOfNestedFunctions(const ASTPtr & ast, const ContextPtr & context);

    /// Calls `evaluateArgumentsOfTableDefinition` for each table function in `ast` that is not nested in a function of
    /// the `remote` family, which does it for its own target.
    static void evaluateArgumentsOfNestedFunctions(const ASTPtr & ast, const ContextPtr & context);

    std::string name;
    bool is_cluster_function;
    PreformattedMessage help_message;
    bool secure;
    /// Names the invoked surface when the addresses expression exceeds the limit. It cannot be
    /// derived from `name` at the point of use: `remoteSecure` shares `name == "remote"`.
    RemoteDescriptionCaller glob_caller;

    ClusterPtr cluster;
    StorageID remote_table_id = StorageID::createEmpty();
    ASTPtr remote_table_function_ptr;
    ASTPtr sharding_key = nullptr;

    /// Changes from a SETTINGS clause among the arguments, applied to the `DistributedSettings`
    /// of the created `StorageDistributed`, e.g. SETTINGS skip_unavailable_shards = 1.
    SettingsChanges settings_changes;
};

}
