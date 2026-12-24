#pragma once

#include <Core/Oracle/ConnectionPool.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/TableNameOrQuery.h>

namespace DB
{

class ASTSetQuery;
class NamedCollection;
struct OracleSettings;
struct StorageID;

/** Allows `SELECT` and `INSERT` queries on a table of an Oracle Database, or `SELECT` queries on the result
  * of a query executed by it. The server is accessed with a client of the Oracle Net protocol implemented
  * in ClickHouse (see `Core/Oracle`), without the Oracle client libraries, ODBC or JDBC.
  */
class StorageOracle final : public StorageWithCommonVirtualColumns
{
public:
    struct Configuration
    {
        String host;
        UInt16 port = 0;
        String service_name;
        String username;
        String password;
        TableNameOrQuery table_or_query;
        String schema;

        /// The named collection that the arguments refer to, if any.
        String named_collection_name;
    };

    StorageOracle(
        const StorageID & table_id_,
        Oracle::ConnectionPoolPtr pool_,
        const TableNameOrQuery & remote_table_or_query_,
        const String & remote_schema_,
        UInt64 fetch_size_,
        UInt64 insert_batch_size_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        ContextPtr context_);

    String getName() const override { return "Oracle"; }

    /// `read` builds the query for the external database from the query tree in `SelectQueryInfo`
    /// (see `transformQueryForExternalDatabase`).
    bool readRequiresAnalyzedQuery() const override { return true; }

    bool isExternalDatabase() const override { return true; }

    static VirtualColumnsDescription createVirtuals();

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    /// Parses the arguments of the table engine or the table function, or the named collection they refer to.
    /// The settings that the named collection contains are applied to `storage_settings`.
    static Configuration getConfiguration(
        ASTs engine_args, ContextPtr context, OracleSettings & storage_settings,
        const StorageID * table_id = nullptr, const ASTSetQuery * settings = nullptr);

    static Oracle::ConnectionPoolPtr createPool(const Configuration & configuration, const OracleSettings & storage_settings, ContextPtr context);

    static ColumnsDescription getTableStructureFromData(
        const Oracle::ConnectionPoolPtr & pool, const TableNameOrQuery & table_or_query, const String & schema, const ContextPtr & context);

    /// The name of a table or a schema as Oracle reads it in a query: a name in double quotes is taken as is,
    /// any other name is not case sensitive and denotes the name in upper case.
    static String normalizeIdentifier(const String & name, std::string_view description);

private:
    TableNameOrQuery remote_table_or_query;
    String remote_schema;
    Oracle::ConnectionPoolPtr pool;
    UInt64 fetch_size;
    UInt64 insert_batch_size;

    LoggerPtr log;
};

}
