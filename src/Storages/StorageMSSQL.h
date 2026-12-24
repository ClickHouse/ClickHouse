#pragma once

#include <Core/MSSQL/ConnectionPool.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/TableNameOrQuery.h>


namespace DB
{

class ASTSetQuery;
class NamedCollection;
struct MSSQLSettings;

/** Allows `SELECT` and `INSERT` queries on a table of Microsoft SQL Server or Azure SQL.
  *
  * The server is accessed with a client for its protocol (Tabular Data Stream) that is a part of ClickHouse:
  * no ODBC driver and no bridge process are involved. See `Core/MSSQL`.
  */
class StorageMSSQL final : public StorageWithCommonVirtualColumns
{
public:
    struct Configuration
    {
        String host;
        UInt16 port = 1433;
        String database;
        String username;
        String password;
        String schema;
        TableNameOrQuery table_or_query;
        /// The name of the named collection that the arguments were taken from, if any: a table that is created
        /// from the table function depends on it (see `ITableFunction::getUsedNamedCollectionName`).
        String named_collection_name;
    };

    StorageMSSQL(
        const StorageID & table_id_,
        MSSQL::ConnectionPoolPtr pool_,
        const TableNameOrQuery & remote_table_or_query_,
        const String & remote_schema_,
        bool keep_identity_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        ContextPtr context_);

    String getName() const override { return "MSSQL"; }

    /// `read` builds the query for the external database from the query tree in `SelectQueryInfo`
    /// (see `transformQueryForExternalDatabase`).
    bool readRequiresAnalyzedQuery() const override { return true; }

    bool isExternalDatabase() const override { return true; }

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

    /// Parses the arguments of the table engine or of the table function, either the positional ones or a named collection.
    /// The settings that a named collection has are put into `settings`.
    static Configuration getConfiguration(
        ASTs engine_args, ContextPtr context, MSSQLSettings & settings, const StorageID * table_id = nullptr, const ASTSetQuery * settings_ast = nullptr);

    static MSSQL::ConnectionPoolPtr createConnectionPool(const Configuration & configuration, const MSSQLSettings & settings);

    /// Asks SQL Server for the columns of the table or of the query.
    static ColumnsDescription getTableStructureFromData(
        const MSSQL::ConnectionPoolPtr & pool, const TableNameOrQuery & table_or_query, const String & schema, const ContextPtr & context);

private:
    static VirtualColumnsDescription createVirtuals();

    MSSQL::ConnectionPoolPtr pool;
    TableNameOrQuery remote_table_or_query;
    String remote_schema;
    bool keep_identity;

    LoggerPtr log;
};

}
