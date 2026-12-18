#include <Storages/TimeSeries/normalizeTimeSeriesDefinition.h>

#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Databases/IDatabase.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinitionImpl.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUUIDTypeVersion uuid_type_version;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_TABLE;
}

namespace
{
    /// Reads the columns of a table, which must exist.
    ColumnsDescription readTableColumns(const StorageID & table_id, const ContextPtr & context)
    {
        auto resolved_table_id = context->tryResolveStorageID(table_id);
        context->checkAccess(AccessType::SHOW_COLUMNS, resolved_table_id.database_name, resolved_table_id.table_name);
        auto table = DatabaseCatalog::instance().tryGetTable(resolved_table_id, context);
        if (!table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "TimeSeries: Target table {} doesn't exist", table_id.getNameForLogs());
        auto metadata = table->getInMemoryMetadataPtr(context, false);
        return metadata->columns;
    }

    /// Reads the columns of the external target tables of a CREATE query.
    std::map<ViewTarget::Kind, ColumnsDescription> readExternalTargetColumns(const ASTCreateQuery & create_query, const ContextPtr & context)
    {
        std::map<ViewTarget::Kind, ColumnsDescription> result;
        for (auto kind : StorageTimeSeries::getTargetKinds())
        {
            if (create_query.hasTargetTableID(kind))
                result[kind] = readTableColumns(create_query.getTargetTableID(kind), context);
        }
        return result;
    }

    /// Reads the stored CREATE query of the table from the clause `AS <other_table>` of `create_query`.
    boost::intrusive_ptr<const ASTCreateQuery> readASCreateQuery(const ASTCreateQuery & create_query, const ContextPtr & context)
    {
        chassert(!create_query.as_table.empty());
        auto as_database = context->resolveDatabase(create_query.as_database);
        context->checkAccess(AccessType::SHOW_COLUMNS, as_database, create_query.as_table);
        return boost::static_pointer_cast<const ASTCreateQuery>(
            DatabaseCatalog::instance().getDatabase(as_database)->getCreateTableQuery(create_query.as_table, context));
    }
}


void normalizeTimeSeriesDefinition(ASTCreateQuery & create_query, const ContextPtr & context, LoadingStrictnessLevel mode, bool is_restore_from_backup)
{
    chassert(create_query.is_time_series_table);

    NormalizeTimeSeriesDefinitionParams params;
    params.mode = mode;
    params.is_restore_from_backup = is_restore_from_backup;

    /// Only a new table needs the information from outside its definition; the other tables must exist then
    /// (on ATTACH they may not be loaded yet).
    if (params.isNewTable())
    {
        params.query_settings = &context->getSettingsRef();
        params.external_target_columns = readExternalTargetColumns(create_query, context);

        if (!create_query.as_table.empty())
        {
            params.as_create_query = readASCreateQuery(create_query, context);

            /// `SHOW CREATE TABLE` masks credentials, but the copy can evaluate them, so copying them needs its own access check.
            params.check_copied_definition = [&](const IAST & definition)
            {
                if (!definition.hasSecretParts())
                    return;
                auto as_database = context->resolveDatabase(create_query.as_database);
                /// Reads of the source go through its target tables, so the check looks at their row policies too.
                std::vector<StoragePtr> targets;
                auto source = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable({as_database, create_query.as_table}, context));
                if (const auto * time_series = source->as<StorageTimeSeries>())
                    for (auto kind : StorageTimeSeries::getTargetKinds())
                        if (time_series->hasTarget(kind))
                            targets.push_back(time_series->getTargetTable(kind, context));
                InterpreterCreateQuery::checkAccessToCopyMaskedDefinition(context, as_database, create_query.as_table, targets);
            };
        }

        /// Only a primary, user-issued CREATE materializes the `uuid_type_version` setting into the stored types of the
        /// inner columns - never a secondary CREATE (a replica or a DDL worker replaying an already-normalized query),
        /// an ATTACH or a restore from a backup: those must keep the types exactly as they are stored.
        /// Mirrors the gate of `InterpreterCreateQuery::getColumnsDescription`.
        const bool normalize_on_create = (mode == LoadingStrictnessLevel::CREATE)
            && !context->isDDLOrOnClusterInternal()
            && !is_restore_from_backup;
        if (normalize_on_create)
        {
            params.uuid_type_version = context->getSettingsRef()[Setting::uuid_type_version];
            if (!UserDefinedSQLFunctionFactory::instance().empty())
                params.expand_user_defined_functions = [&context](ASTPtr & ast) { UserDefinedSQLFunctionVisitor::visit(ast, context); };
        }
    }

    normalizeTimeSeriesDefinitionImpl(create_query, params);
}

}
