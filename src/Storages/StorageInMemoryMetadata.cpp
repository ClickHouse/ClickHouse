#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Access/AccessControl.h>
#include <Access/DefinerDependencies.h>
#include <Access/User.h>

#include <Core/Settings.h>

#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeEnum.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TreeRewriter.h>
#include <IO/Operators.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/VirtualColumnsDescription.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsSQLSecurityViewIsolation sql_security_view_isolation;
}

namespace ErrorCodes
{
    extern const int COLUMN_QUERIED_MORE_THAN_ONCE;
    extern const int DUPLICATE_COLUMN;
    extern const int EMPTY_LIST_OF_COLUMNS_QUERIED;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int TYPE_MISMATCH;
    extern const int EMPTY_LIST_OF_COLUMNS_PASSED;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_FUNCTION;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
}

StorageInMemoryMetadata::StorageInMemoryMetadata(const StorageInMemoryMetadata & other)
    : columns(other.columns)
    , virtuals(other.virtuals)
    , add_minmax_index_for_numeric_columns(other.add_minmax_index_for_numeric_columns)
    , add_minmax_index_for_string_columns(other.add_minmax_index_for_string_columns)
    , add_minmax_index_for_temporal_columns(other.add_minmax_index_for_temporal_columns)
    , add_minmax_index_for_block_number_column(other.add_minmax_index_for_block_number_column)
    , add_minmax_index_for_block_offset_column(other.add_minmax_index_for_block_offset_column)
    , escape_index_filenames(other.escape_index_filenames)
    , secondary_indices(other.secondary_indices)
    , constraints(other.constraints)
    , projections(other.projections.clone())
    , minmax_count_projection(
          other.minmax_count_projection ? std::optional<ProjectionDescription>(other.minmax_count_projection->clone()) : std::nullopt)
    , partition_key(other.partition_key)
    , primary_key(other.primary_key)
    , sorting_key(other.sorting_key)
    , sampling_key(other.sampling_key)
    , unique_key(other.unique_key)
    , column_ttls_by_name(other.column_ttls_by_name)
    , table_ttl(other.table_ttl)
    , settings_changes(other.settings_changes)
    , settings_changes_names(other.settings_changes_names)
    , select(other.select)
    , refresh(other.refresh ? other.refresh->clone() : nullptr)
    , definer(other.definer)
    , sql_security_type(other.sql_security_type)
    , comment(other.comment)
    , metadata_version(other.metadata_version)
    , datalake_table_state(other.datalake_table_state)
{
}

StorageInMemoryMetadata & StorageInMemoryMetadata::operator=(const StorageInMemoryMetadata & other)
{
    if (&other == this)
        return *this;

    columns = other.columns;
    virtuals = other.virtuals;
    add_minmax_index_for_numeric_columns = other.add_minmax_index_for_numeric_columns;
    add_minmax_index_for_string_columns = other.add_minmax_index_for_string_columns;
    add_minmax_index_for_temporal_columns = other.add_minmax_index_for_temporal_columns;
    add_minmax_index_for_block_number_column = other.add_minmax_index_for_block_number_column;
    add_minmax_index_for_block_offset_column = other.add_minmax_index_for_block_offset_column;
    escape_index_filenames = other.escape_index_filenames;
    secondary_indices = other.secondary_indices;
    constraints = other.constraints;
    projections = other.projections.clone();
    if (other.minmax_count_projection)
        minmax_count_projection = other.minmax_count_projection->clone();
    else
        minmax_count_projection = std::nullopt;
    partition_key = other.partition_key;
    primary_key = other.primary_key;
    sorting_key = other.sorting_key;
    sampling_key = other.sampling_key;
    unique_key = other.unique_key;
    column_ttls_by_name = other.column_ttls_by_name;
    table_ttl = other.table_ttl;
    settings_changes = other.settings_changes;
    settings_changes_names = other.settings_changes_names;
    select = other.select;
    refresh = other.refresh ? other.refresh->clone() : nullptr;
    definer = other.definer;
    sql_security_type = other.sql_security_type;
    comment = other.comment;
    metadata_version = other.metadata_version;
    datalake_table_state = other.datalake_table_state;

    return *this;
}

void StorageInMemoryMetadata::setComment(const String & comment_)
{
    comment = comment_;
}

void StorageInMemoryMetadata::setSQLSecurity(const ASTSQLSecurity & sql_security)
{
    if (sql_security.definer)
        definer = sql_security.definer->toString();
    else
        definer = std::nullopt;

    sql_security_type = sql_security.type;
}

void StorageInMemoryMetadata::addDefinerDependency(const StorageID & table_id) const
{
    if (sql_security_type != SQLSecurityType::DEFINER)
        return;

    /// A stored definition is loaded as it is, so a `DEFINER = CURRENT_USER` in it has no user to resolve to.
    if (!definer)
        throw Exception(
            ErrorCodes::INCORRECT_QUERY,
            "Cannot resolve DEFINER = CURRENT_USER of {} without a current user. "
            "If the definer is a user named `CURRENT_USER`, quote it in the stored definition",
            table_id.getNameForLogs());

    DefinerDependencies::instance().addDependency(*definer, table_id);
}

void StorageInMemoryMetadata::updateDefinerDependency(const StorageID & table_id) const
{
    if (sql_security_type == SQLSecurityType::DEFINER)
        addDefinerDependency(table_id);
    else
        DefinerDependencies::instance().removeDependencies(table_id);
}

void StorageInMemoryMetadata::removeDefinerDependency(const StorageID & table_id) const
{
    if (sql_security_type == SQLSecurityType::DEFINER)
        DefinerDependencies::instance().removeDependencies(table_id);
}

UUID StorageInMemoryMetadata::getDefinerID(DB::ContextPtr context) const
{
    if (!definer)
    {
        if (const auto definer_id = context->getUserID())
            return *definer_id;

        throw Exception(ErrorCodes::LOGICAL_ERROR, "No user in context for sub query execution.");
    }

    const auto & access_control = context->getAccessControl();
    return access_control.getID<User>(*definer);
}

namespace
{

/// Custom-key parallel replicas evaluate a user-supplied expression over the body's columns; turn them off there.
void dropParallelReplicasCustomKey(Context & body_context)
{
    body_context.setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
    body_context.setSetting("parallel_replicas_custom_key", String{});
}

}

ContextMutablePtr StorageInMemoryMetadata::getSQLSecurityOverriddenContext(ContextPtr context, const ClientInfo * client_info) const
{
    if (!sql_security_type)
        return Context::createCopy(context);

    if (sql_security_type == SQLSecurityType::INVOKER)
        return Context::createCopy(context);

    auto new_context = Context::createCopy(context->getGlobalContext());
    if (client_info)
        new_context->setClientInfo(*client_info);
    else
        new_context->setClientInfo(context->getClientInfo());
    new_context->makeQueryContext();
    new_context->setSQLSecurityOverriddenBody(true);

    const auto & database = context->getCurrentDatabase();
    if (!database.empty() && database != new_context->getCurrentDatabase())
        new_context->setCurrentDatabase(database);

    new_context->setInsertionTable(context->getInsertionTable(), context->getInsertionTableColumnNames(), context->getInsertionTableColumnsDescription());
    new_context->setInsertSource(context->getInsertSource());
    new_context->setProgressCallback(context->getProgressCallback());
    new_context->setProcessListElement(context->getProcessListElement());
    /// A part of the outer query: plan it from the same snapshot.
    new_context->shareQueryMaxThreadsSnapshot(*context);
    if (context->isBackgroundContext())
        new_context->setBackgroundOperation();
    /// Carry the outer query's normalized hash so that `NORMALIZED_QUERY_HASH` quotas keep bucketing
    /// per query pattern when the pipeline runs under a fresh SQL-security-overridden context (the
    /// `DEFINER`/`NONE` branch starts from the global context, where the hash would otherwise be 0).
    new_context->setNormalizedQueryHash(context->getNormalizedQueryHash());
    /// The analyze mode must reach every join the report walker can reach, including the joins of
    /// this view's inner query. So must the mark of the automatic mode's plan with parallel replicas,
    /// and the mark of a scope below a value-changing SETTINGS clause.
    new_context->setJoinAnalyzeMode(context->getJoinAnalyzeMode());
    new_context->setIsAutomaticParallelReplicasProbe(context->isAutomaticParallelReplicasProbe());
    new_context->setSettingsDifferFromEnclosingScope(context->settingsDifferFromEnclosingScope());
    new_context->setIsExplain(context->isExplain());
    if (context->isExplainWhatIf())
        new_context->setExplainWhatIf();

    if (context->getCurrentTransaction())
        new_context->setCurrentTransaction(context->getCurrentTransaction());

    if (context->getZooKeeperMetadataTransaction())
        new_context->initZooKeeperMetadataTransaction(context->getZooKeeperMetadataTransaction());

    // parallel replicas related
    if (context->canUseTaskBasedParallelReplicas() && context->hasMergeTreeAllRangesCallback())
    {
        new_context->setMergeTreeAllRangesCallback(context->getMergeTreeAllRangesCallback());
        new_context->setMergeTreeReadTaskCallback(context->getMergeTreeReadTaskCallback());
        new_context->setBlockMarshallingCallback(context->getBlockMarshallingCallback());
    }

    /// Transport wiring, not invoker identity: a cluster table function inside the view sends its
    /// read-task request over this callback, and only the initiator can decide whether to serve it.
    if (context->hasClusterFunctionReadTaskCallback())
        new_context->setClusterFunctionReadTaskCallback(context->getClusterFunctionReadTaskCallback());

    auto changed_settings = context->getSettingsRef().changes();
    /// Invoker filters must not be injected into a DEFINER/NONE body.
    changed_settings.removeSetting("additional_table_filters");
    changed_settings.removeSetting("additional_result_filter");
    changed_settings.removeSetting("cluster_table_function_pushed_down_filter");
    /// Only the definer decides how much a view shows about the rows it hides.
    changed_settings.removeSetting("sql_security_view_isolation");
    /// Nor may the invoker make a write through the view replace the data of its target.
    changed_settings.removeSettings({"engine_file_truncate_on_insert", "s3_truncate_on_insert", "azure_truncate_on_insert", "hdfs_truncate_on_insert"});

    /// Internal initiator-set settings: kept for secondary queries so that followers read their slice of a body's SAMPLE,
    /// dropped for an initial query where only the invoker could supply them. The query kind is client-declared, not authenticated.
    if (context->getClientInfo().query_kind != ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        changed_settings.removeSetting("parallel_replicas_count");
        changed_settings.removeSetting("parallel_replica_offset");
    }

    /// Relative sources in the body resolve against the base of the definer, not one that the invoker chooses.
    changed_settings.removeSettings({"url_base", "s3_base"});

    /// Drop the invoker's key even if only the definer's profile activates it.
    const bool drop_custom_key = context->canUseParallelReplicasCustomKey() || changed_settings.tryGet("parallel_replicas_custom_key");

    if (sql_security_type == SQLSecurityType::NONE)
    {
        /// The profile of a `NONE` view decides how it is read, before the invoker's settings (and `compatibility`) are applied.
        new_context->setSQLSecurityViewIsolationOfBody(new_context->getSettingsRef()[Setting::sql_security_view_isolation]);
        new_context->applySettingsChanges(changed_settings);
        if (drop_custom_key)
            dropParallelReplicasCustomKey(*new_context);
    }
    else
    {
        new_context->setUser(getDefinerID(context));

        /// `Context::setUser` only sets the access-control identity (`user_id`); it does not touch the
        /// user names in `ClientInfo`. That is harmless when there is an invoker whose names were copied
        /// above, but a scheduled refresh of a refreshable materialized view builds its context from the
        /// global context, where `current_user`, `initial_user` and `authenticated_user` are empty.
        /// `RemoteQueryExecutor` sends the names as-is, and a shard that accepts the interserver
        /// `<secret>` treats an empty `initial_user` as "interserver mode": it skips authentication
        /// (see `TCPHandler::receiveQuery`) and executes the query with full access
        /// (see `Context::getAccess`, `full_access = !user_id`). Stamp the definer into the empty fields
        /// so the remote leg of the query is bounded by the same identity as the local one. Non-empty
        /// fields are left alone so `currentUser` inside an ordinary `DEFINER` view still returns the
        /// invoker. `AsynchronousInsertQueue` and `InterpreterExecuteAsQuery` do the same.
        {
            const auto & new_client_info = new_context->getClientInfo();
            const bool current_user_empty = new_client_info.current_user.empty();
            const bool initial_user_empty = new_client_info.initial_user.empty();
            const bool authenticated_user_empty = new_client_info.authenticated_user.empty();

            if (current_user_empty || initial_user_empty || authenticated_user_empty)
            {
                const auto definer_name = new_context->getUserName();
                if (current_user_empty)
                    new_context->setCurrentUserName(definer_name);
                if (initial_user_empty)
                {
                    new_context->setInitialUserName(definer_name);
                    /// The shard authenticates the definer by `initial_user` and checks `initial_address`
                    /// against the allowed hosts of that user. Without an invoker, the address is the
                    /// unspecified `0.0.0.0`, which only matches users with `HOST ANY`. The query is
                    /// produced by this server itself, so present it as coming from the local host.
                    if (!new_client_info.initial_address || new_client_info.initial_address->host().isWildcard())
                        new_context->setInitialAddress(Poco::Net::SocketAddress(Poco::Net::IPAddress("127.0.0.1"), 0));
                }
                if (authenticated_user_empty)
                    new_context->setAuthenticatedUserName(definer_name);
            }
        }

        /// The definer decides how the view is read, before the invoker's settings (and `compatibility`) are applied.
        new_context->setSQLSecurityViewIsolationOfBody(new_context->getSettingsRef()[Setting::sql_security_view_isolation]);
        new_context->clampToSettingsConstraints(changed_settings, SettingSource::QUERY);
        new_context->applySettingsChanges(changed_settings);
        new_context->setSetting("allow_ddl", 1);
        /// After the constraints: the definer's profile must not be able to keep the invoker's key alive.
        if (drop_custom_key)
            dropParallelReplicasCustomKey(*new_context);
    }

    /// After the definer's profile has been applied: it can enable parallel replicas on its own.
    restrictSQLSecurityOverriddenSettings(*new_context);
    return new_context;
}

void StorageInMemoryMetadata::restrictSQLSecurityOverriddenSettings(Context & context)
{
    context.restrictParallelReplicasInSQLSecurityOverriddenBody();

    /// The obsolete `allow_experimental_analyzer` is normalized in `executeQuery`, which this context
    /// does not go through: it starts from the global context and then takes the definer's profile,
    /// and a settings profile is applied without consulting the constraints that refuse a `0`. The
    /// body of this view is analyzed by the analyzer either way, so a `0` left here would only make
    /// `getSetting` inside the body report an analysis that did not happen.
    if (!context.getSettingsRef()[Setting::allow_experimental_analyzer])
        context.setSetting("allow_experimental_analyzer", true);
}

void StorageInMemoryMetadata::setColumns(ColumnsDescription columns_)
{
    if (columns_.getAllPhysical().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Empty list of columns passed");
    columns = std::move(columns_);
}

void StorageInMemoryMetadata::setVirtuals(VirtualColumnsDescription virtuals_)
{
    virtuals = std::move(virtuals_);
}

void StorageInMemoryMetadata::setSecondaryIndices(IndicesDescription secondary_indices_)
{
    secondary_indices = std::move(secondary_indices_);
}

void StorageInMemoryMetadata::setConstraints(ConstraintsDescription constraints_)
{
    constraints = std::move(constraints_);
}

void StorageInMemoryMetadata::setProjections(ProjectionsDescription projections_)
{
    projections = std::move(projections_);
}

void StorageInMemoryMetadata::setTableTTLs(const TTLTableDescription & table_ttl_)
{
    table_ttl = table_ttl_;
}

void StorageInMemoryMetadata::setColumnTTLs(const TTLColumnsDescription & column_ttls_by_name_)
{
    column_ttls_by_name = column_ttls_by_name_;
}

void StorageInMemoryMetadata::setSettingsChanges(const ASTPtr & settings_changes_)
{
    settings_changes_names.clear();
    if (settings_changes_)
    {
        settings_changes = settings_changes_->formatWithSecretsOneLine<SecretString>();
        for (const auto & change : settings_changes_->as<const ASTSetQuery &>().changes)
            settings_changes_names.push_back(change.name);
    }
    else
        settings_changes.reset();
}

void StorageInMemoryMetadata::setSelectQuery(const SelectQueryDescription & select_)
{
    select = select_;
}

void StorageInMemoryMetadata::setRefresh(ASTPtr refresh_)
{
    refresh = refresh_;
}

void StorageInMemoryMetadata::setMetadataVersion(int32_t metadata_version_)
{
    metadata_version = metadata_version_;
}

void StorageInMemoryMetadata::setDataLakeTableState(const DataLakeTableStateSnapshot & datalake_table_state_)
{
    datalake_table_state = datalake_table_state_;
}

StorageInMemoryMetadata StorageInMemoryMetadata::withMetadataVersion(int32_t metadata_version_) const
{
    StorageInMemoryMetadata copy(*this);
    copy.setMetadataVersion(metadata_version_);
    return copy;
}

StorageInMemoryMetadata StorageInMemoryMetadata::withVirtuals(VirtualColumnsDescription virtual_columns_) const
{
    StorageInMemoryMetadata copy(*this);
    copy.setVirtuals(std::move(virtual_columns_));
    return copy;
}

const ColumnsDescription & StorageInMemoryMetadata::getColumns() const
{
    return columns;
}

const IndicesDescription & StorageInMemoryMetadata::getSecondaryIndices() const
{
    return secondary_indices;
}

bool StorageInMemoryMetadata::hasSecondaryIndices() const
{
    return !secondary_indices.empty();
}

const ConstraintsDescription & StorageInMemoryMetadata::getConstraints() const
{
    return constraints;
}

const ProjectionsDescription & StorageInMemoryMetadata::getProjections() const
{
    return projections;
}

bool StorageInMemoryMetadata::hasProjections() const
{
    return !projections.empty();
}

const TTLTableDescription & StorageInMemoryMetadata::getTableTTLs() const
{
    return table_ttl;
}

bool StorageInMemoryMetadata::hasAnyTableTTL() const
{
    return hasAnyMoveTTL() || hasRowsTTL() || hasAnyRecompressionTTL() || hasAnyGroupByTTL() || hasAnyRowsWhereTTL();
}

bool StorageInMemoryMetadata::hasOnlyRowsTTL() const
{
    bool has_any_other_ttl = hasAnyMoveTTL() || hasAnyRecompressionTTL() || hasAnyGroupByTTL() || hasAnyRowsWhereTTL() || hasAnyColumnTTL();
    return hasRowsTTL() && !has_any_other_ttl;
}

const TTLColumnsDescription & StorageInMemoryMetadata::getColumnTTLs() const
{
    return column_ttls_by_name;
}

bool StorageInMemoryMetadata::hasAnyColumnTTL() const
{
    return !column_ttls_by_name.empty();
}

const TTLDescription & StorageInMemoryMetadata::getRowsTTL() const
{
    return table_ttl.rows_ttl;
}

bool StorageInMemoryMetadata::hasRowsTTL() const
{
    return table_ttl.rows_ttl.expression_ast != nullptr;
}

const TTLDescriptions & StorageInMemoryMetadata::getRowsWhereTTLs() const
{
    return table_ttl.rows_where_ttl;
}

bool StorageInMemoryMetadata::hasAnyRowsWhereTTL() const
{
    return !table_ttl.rows_where_ttl.empty();
}

const TTLDescriptions & StorageInMemoryMetadata::getMoveTTLs() const
{
    return table_ttl.move_ttl;
}

bool StorageInMemoryMetadata::hasAnyMoveTTL() const
{
    return !table_ttl.move_ttl.empty();
}

const TTLDescriptions & StorageInMemoryMetadata::getRecompressionTTLs() const
{
    return table_ttl.recompression_ttl;
}

bool StorageInMemoryMetadata::hasAnyRecompressionTTL() const
{
    return !table_ttl.recompression_ttl.empty();
}

const TTLDescriptions & StorageInMemoryMetadata::getGroupByTTLs() const
{
    return table_ttl.group_by_ttl;
}

bool StorageInMemoryMetadata::hasAnyGroupByTTL() const
{
    return !table_ttl.group_by_ttl.empty();
}

ColumnDependencies StorageInMemoryMetadata::getColumnDependencies(
    const NameSet & updated_columns,
    bool include_ttl_target,
    const HasDependencyCallback & has_dependency) const
{
    if (updated_columns.empty())
        return {};

    ColumnDependencies res;

    NameSet indices_columns;
    NameSet projections_columns;
    NameSet required_ttl_columns;
    NameSet updated_ttl_columns;

    auto add_dependent_columns = [&updated_columns](const Names & required_columns, auto & to_set, bool is_projection = false)
    {
        for (const auto & dependency : required_columns)
        {
            /// useful in the case of lightweight delete with wide part and option of rebuild projection
            if (is_projection && updated_columns.contains(RowExistsColumn::name))
            {
                to_set.insert(required_columns.begin(), required_columns.end());
                return true;
            }

            if (updated_columns.contains(dependency))
            {
                to_set.insert(required_columns.begin(), required_columns.end());
                return true;
            }
        }

        return false;
    };

    for (const auto & index : getSecondaryIndices())
    {
        if (has_dependency(index.name, ColumnDependency::SKIP_INDEX))
            add_dependent_columns(index.expression->getRequiredColumns(), indices_columns);
    }

    for (const auto & projection : getProjections())
    {
        if (!has_dependency(projection.name, ColumnDependency::PROJECTION))
            continue;

        /// A projection can require a subcolumn (`j.a`) of an updated column (`j`). Its new value is taken from
        /// the updated column, so that column is the dependency; reading the subcolumn would give the old value.
        Names required_columns;
        for (const auto & column : projection.getRequiredColumns())
        {
            auto column_in_storage = getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, column);
            String name_in_storage = column_in_storage ? column_in_storage->getNameInStorage() : column;
            if (updated_columns.contains(name_in_storage))
                required_columns.push_back(std::move(name_in_storage));
            else
                required_columns.push_back(column);
        }
        add_dependent_columns(required_columns, projections_columns, true);
    }

    auto add_for_rows_ttl = [&](const auto & expression, auto & to_set)
    {
        if (add_dependent_columns(expression.getNames(), to_set) && include_ttl_target)
        {
            /// Filter all columns, if rows TTL expression have to be recalculated.
            for (const auto & column : getColumns().getAllPhysical())
                updated_ttl_columns.insert(column.name);
        }
    };

    if (hasRowsTTL())
        add_for_rows_ttl(getRowsTTL().expression_columns, required_ttl_columns);

    for (const auto & entry : getRowsWhereTTLs())
    {
        add_for_rows_ttl(entry.expression_columns, required_ttl_columns);
        add_for_rows_ttl(entry.where_expression_columns, required_ttl_columns);
    }

    for (const auto & entry : getGroupByTTLs())
        add_for_rows_ttl(entry.expression_columns, required_ttl_columns);

    for (const auto & entry : getRecompressionTTLs())
        add_dependent_columns(entry.expression_columns.getNames(), required_ttl_columns);

    for (const auto & [name, entry] : getColumnTTLs())
    {
        if (add_dependent_columns(entry.expression_columns.getNames(), required_ttl_columns) && include_ttl_target)
            updated_ttl_columns.insert(name);
    }

    for (const auto & entry : getMoveTTLs())
        add_dependent_columns(entry.expression_columns.getNames(), required_ttl_columns);

    for (const auto & column : indices_columns)
        res.emplace(column, ColumnDependency::SKIP_INDEX);
    for (const auto & column : projections_columns)
        res.emplace(column, ColumnDependency::PROJECTION);
    for (const auto & column : required_ttl_columns)
        res.emplace(column, ColumnDependency::TTL_EXPRESSION);
    for (const auto & column : updated_ttl_columns)
        res.emplace(column, ColumnDependency::TTL_TARGET);

    return res;
}

Block StorageInMemoryMetadata::getSampleBlockInsertable() const
{
    Block res;

    for (const auto & column : getColumns().getInsertable())
        res.insert({column.type->createColumn(), column.type, column.name});

    return res;
}

Block StorageInMemoryMetadata::getSampleBlockNonMaterialized() const
{
    Block res;

    for (const auto & column : getColumns().getOrdinary())
        res.insert({column.type->createColumn(), column.type, column.name});

    return res;
}

bool StorageInMemoryMetadata::isVirtualColumn(const String & column_name) const
{
    /// Virtual column may be overridden by real column
    return !columns.has(column_name) && virtuals.has(column_name);
}

Block StorageInMemoryMetadata::getSampleBlockWithVirtuals(VirtualsKind kind, VirtualsMaterializationPlace place) const
{
    auto res = getSampleBlock();

    /// Virtual columns must be appended after ordinary, because user can override them.
    for (const auto & column : virtuals.getSampleBlock(kind, place).getNamesAndTypesList())
        res.insert({column.type->createColumn(), column.type, column.name});

    return res;
}

ColumnsDescription StorageInMemoryMetadata::getColumnsWithVirtuals() const
{
    ColumnsDescription res = columns;
    for (const auto & virtual_column : virtuals.toColumnsDescription(VirtualsKind::All, VirtualsMaterializationPlace::All))
        if (!res.has(virtual_column.name))
            res.add(virtual_column);
    return res;
}

Block StorageInMemoryMetadata::getSampleBlock() const
{
    Block res;

    for (const auto & column : getColumns().getAllPhysical())
        res.insert({column.type->createColumn(), column.type, column.name});

    return res;
}

Block StorageInMemoryMetadata::getSampleBlockWithSubcolumns() const
{
    Block res;

    for (const auto & column : getColumns().get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()))
        res.insert({column.type->createColumn(), column.type, column.name});

    return res;
}

const KeyDescription & StorageInMemoryMetadata::getPartitionKey() const
{
    return partition_key;
}

bool StorageInMemoryMetadata::isPartitionKeyDefined() const
{
    return partition_key.definition_ast != nullptr;
}

bool StorageInMemoryMetadata::hasPartitionKey() const
{
    return !partition_key.column_names.empty();
}

Names StorageInMemoryMetadata::getColumnsRequiredForPartitionKey() const
{
    if (hasPartitionKey())
        return partition_key.expression->getRequiredColumns();
    return {};
}


const KeyDescription & StorageInMemoryMetadata::getSortingKey() const
{
    return sorting_key;
}

bool StorageInMemoryMetadata::isSortingKeyDefined() const
{
    return sorting_key.definition_ast != nullptr;
}

bool StorageInMemoryMetadata::hasSortingKey() const
{
    return !sorting_key.column_names.empty();
}

Names StorageInMemoryMetadata::getColumnsRequiredForSortingKey() const
{
    if (hasSortingKey())
        return sorting_key.expression->getRequiredColumns();
    return {};
}

Names StorageInMemoryMetadata::getSortingKeyColumns() const
{
    if (hasSortingKey())
        return sorting_key.column_names;
    return {};
}

std::vector<bool> StorageInMemoryMetadata::getSortingKeyReverseFlags() const
{
    if (hasSortingKey())
        return sorting_key.reverse_flags;
    return {};
}

const KeyDescription & StorageInMemoryMetadata::getSamplingKey() const
{
    return sampling_key;
}

bool StorageInMemoryMetadata::isSamplingKeyDefined() const
{
    return sampling_key.definition_ast != nullptr;
}

bool StorageInMemoryMetadata::hasSamplingKey() const
{
    return !sampling_key.column_names.empty();
}

Names StorageInMemoryMetadata::getColumnsRequiredForSampling() const
{
    if (hasSamplingKey())
        return sampling_key.expression->getRequiredColumns();
    return {};
}

const KeyDescription & StorageInMemoryMetadata::getPrimaryKey() const
{
    return primary_key;
}

bool StorageInMemoryMetadata::isPrimaryKeyDefined() const
{
    return primary_key.definition_ast != nullptr;
}

bool StorageInMemoryMetadata::hasPrimaryKey() const
{
    return !primary_key.column_names.empty();
}

Names StorageInMemoryMetadata::getColumnsRequiredForPrimaryKey() const
{
    if (hasPrimaryKey())
        return primary_key.expression->getRequiredColumns();
    return {};
}

Names StorageInMemoryMetadata::getPrimaryKeyColumns() const
{
    if (!primary_key.column_names.empty())
        return primary_key.column_names;
    return {};
}

NameSet StorageInMemoryMetadata::getStorageColumnsRequiredForKeys() const
{
    NameSet result;
    for (const auto & required : {getColumnsRequiredForPartitionKey(), getColumnsRequiredForSortingKey(), getColumnsRequiredForPrimaryKey()})
    {
        for (const auto & name : required)
        {
            if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
                result.insert(column->getNameInStorage());
            else
                result.insert(name);
        }
    }
    return result;
}

const KeyDescription & StorageInMemoryMetadata::getUniqueKey() const
{
    return unique_key;
}

bool StorageInMemoryMetadata::isUniqueKeyDefined() const
{
    return unique_key.definition_ast != nullptr;
}

bool StorageInMemoryMetadata::hasUniqueKey() const
{
    return !unique_key.column_names.empty();
}

Names StorageInMemoryMetadata::getUniqueKeyColumns() const
{
    return unique_key.column_names;
}

ASTPtr StorageInMemoryMetadata::getSettingsChanges() const
{
    if (!settings_changes)
        return nullptr;

    if (settings_changes->empty())
    {
        auto empty_settings_changes = make_intrusive<ASTSetQuery>();
        empty_settings_changes->is_standalone = false;
        return empty_settings_changes;
    }

    ParserSetQuery parser(/* parse_only_internals_ = */ true);
    return parseQueryFromText(parser, *settings_changes);
}

bool StorageInMemoryMetadata::hasSettingChange(const String & setting_name) const
{
    return std::ranges::contains(settings_changes_names, setting_name);
}

Field StorageInMemoryMetadata::getSettingChange(const String & setting_name) const
{
    if (!settings_changes)
        return Field();

    const auto settings_changes_ast = getSettingsChanges();
    const auto & changes = settings_changes_ast->as<const ASTSetQuery &>().changes;
    auto it = std::ranges::find_if(changes.rbegin(), changes.rend(), [&](const SettingChange & change) { return change.name == setting_name; });
    return it != changes.rend() ? it->value : Field();
}

const SelectQueryDescription & StorageInMemoryMetadata::getSelectQuery() const
{
    return select;
}

bool StorageInMemoryMetadata::hasSelectQuery() const
{
    return select.select_query != nullptr;
}

bool StorageInMemoryMetadata::hasStatistics() const
{
    for (const auto & column : columns)
    {
        if (!column.statistics.empty())
            return true;
    }
    return false;
}

namespace
{
    using NamesAndTypesMap = HashMapWithSavedHash<std::string_view, const IDataType *, StringViewHash>;
    using UniqueStrings = HashSetWithSavedHash<std::string_view, StringViewHash>;

    NamesAndTypesMap getColumnsMap(const NamesAndTypesList & columns)
    {
        NamesAndTypesMap res;

        for (const auto & column : columns)
            res.insert({column.name, column.type.get()});

        return res;
    }

    /*
     * This function checks compatibility of enums. It returns true if:
     * 1. Both types are enums.
     * 2. The first type can represent all possible values of the second one.
     * 3. Both types require the same amount of memory.
     */
    bool isCompatibleEnumTypes(const IDataType * lhs, const IDataType * rhs)
    {
        if (IDataTypeEnum const * enum_type = dynamic_cast<IDataTypeEnum const *>(lhs))
        {
            if (!enum_type->contains(*rhs))
                return false;
            return enum_type->getMaximumSizeOfValueInMemory() == rhs->getMaximumSizeOfValueInMemory();
        }
        return false;
    }
}

String listOfColumns(const NamesAndTypesList & available_columns)
{
    WriteBufferFromOwnString ss;
    for (auto it = available_columns.begin(); it != available_columns.end(); ++it)
    {
        if (it != available_columns.begin())
            ss << ", ";
        ss << it->name;
    }
    return ss.str();
}

void StorageInMemoryMetadata::check(const NamesAndTypesList & provided_columns) const
{
    const NamesAndTypesList & available_columns = getColumns().getAllPhysical();
    const auto columns_map = getColumnsMap(available_columns);

    UniqueStrings unique_names;

    for (const NameAndTypePair & column : provided_columns)
    {
        const auto * it = columns_map.find(column.name);
        if (columns_map.end() == it)
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "There is no column with name {}. There are columns: {}",
                column.name,
                listOfColumns(available_columns));

        const auto * available_type = it->getMapped();

        if (!column.type->equals(*available_type)
            && !isCompatibleEnumTypes(available_type, column.type.get()))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch for column {}. Column has type {}, got type {}",
                column.name,
                available_type->getName(),
                column.type->getName());

        if (unique_names.contains(column.name))
            throw Exception(ErrorCodes::COLUMN_QUERIED_MORE_THAN_ONCE,
                "Column {} queried more than once",
                column.name);

        unique_names.insert(column.name);
    }
}

void StorageInMemoryMetadata::check(const NamesAndTypesList & provided_columns, const Names & column_names) const
{
    const NamesAndTypesList & available_columns = getColumns().getAllPhysical();
    const auto available_columns_map = getColumnsMap(available_columns);
    const auto & provided_columns_map = getColumnsMap(provided_columns);

    if (column_names.empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_QUERIED, "Empty list of columns queried. There are columns: {}",
            listOfColumns(available_columns));

    UniqueStrings unique_names;

    for (const String & name : column_names)
    {
        const auto * it = provided_columns_map.find(name);
        if (provided_columns_map.end() == it)
            continue;

        const auto * jt = available_columns_map.find(name);
        if (available_columns_map.end() == jt)
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "There is no column with name {}. There are columns: {}",
                name,
                listOfColumns(available_columns));

        const auto * provided_column_type = it->getMapped();
        const auto * available_column_type = jt->getMapped();

        if (!provided_column_type->equals(*available_column_type)
            && !isCompatibleEnumTypes(available_column_type, provided_column_type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch for column {}. Column has type {}, got type {}",
                name,
                available_column_type->getName(),
                provided_column_type->getName());

        if (unique_names.contains(name))
            throw Exception(ErrorCodes::COLUMN_QUERIED_MORE_THAN_ONCE,
                "Column {} queried more than once",
                name);

        unique_names.insert(name);
    }
}

void StorageInMemoryMetadata::check(const Block & block, bool need_all) const
{
    const NamesAndTypesList & available_columns = getColumns().getAllPhysical();
    const auto columns_map = getColumnsMap(available_columns);

    NameSet names_in_block;

    block.checkNumberOfRows();

    for (const auto & column : block)
    {
        if (names_in_block.contains(column.name))
            throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Duplicate column {} in block", column.name);

        names_in_block.insert(column.name);

        const auto * it = columns_map.find(column.name);
        if (columns_map.end() == it)
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "There is no column with name {}. There are columns: {}",
                column.name,
                listOfColumns(available_columns));

        const auto * available_type = it->getMapped();
        if (!column.type->equals(*available_type)
            && !isCompatibleEnumTypes(available_type, column.type.get()))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch for column {}. Column has type {}, got type {}",
                column.name,
                available_type->getName(),
                column.type->getName());
    }

    if (need_all && names_in_block.size() < columns_map.size())
    {
        for (const auto & available_column : available_columns)
        {
            if (!names_in_block.contains(available_column.name))
                throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Expected column {}", available_column.name);
        }
    }
}

std::unordered_map<std::string, ColumnSize> StorageInMemoryMetadata::getFakeColumnSizes() const
{
    std::unordered_map<std::string, ColumnSize> sizes;
    for (const auto & col : columns)
        sizes[col.name] = ColumnSize {.marks = 1000, .data_compressed = 100000000, .data_uncompressed = 1000000000};
    return sizes;
}

NameSet StorageInMemoryMetadata::getColumnsWithoutDefaultExpressions(const NamesAndTypesList & exclude) const
{
    auto exclude_map = exclude.getNameToTypeMap();
    NameSet names;
    for (const auto & col : columns)
        if (!col.default_desc.expression && !exclude_map.contains(col.name))
            names.insert(col.name);
    return names;
}

namespace
{

/// Whether the index reads a column that is compressed with a lossy codec.
bool readsLossyColumn(const IndexDescription & index, const ColumnsDescription & columns)
{
    if (!index.expression)
        return false;

    for (const auto & name : index.expression->getRequiredColumns())
    {
        /// The expression may read a subcolumn, whose streams are a part of the streams of its column.
        const auto column_or_subcolumn = columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), name);
        const auto * column = column_or_subcolumn ? columns.tryGet(column_or_subcolumn->getNameInStorage()) : nullptr;
        if (column && hasLossyCodec(*column))
            return true;
    }
    return false;
}

}

void StorageInMemoryMetadata::addImplicitIndicesForColumn(const ColumnDescription & column, ContextPtr context)
{
    // Ephemeral columns are excluded from implicit indices because they are not persisted;
    // this is a key behavioral change (see PR description) to avoid creating indices for columns
    // that do not exist in storage and cannot be indexed.
    if (column.default_desc.kind == ColumnDefaultKind::Ephemeral)
        return;

    // Skip ALIAS columns that are just aliases to other columns (not expressions).
    // Only create implicit indices for ALIAS columns with actual expressions.
    // For example: `a ALIAS b` should be skipped, but `a ALIAS b > 0` should get an index.
    if (column.default_desc.kind == ColumnDefaultKind::Alias && column.default_desc.expression)
    {
        // If the expression is just a simple identifier (column reference), skip creating implicit index
        // because the underlying column will already have its own implicit index if needed.
        if (column.default_desc.expression->as<ASTIdentifier>())
            return;
    }

    if ((isNumber(column.type) && add_minmax_index_for_numeric_columns) || (isString(column.type) && add_minmax_index_for_string_columns)
        || (isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(column.type) && add_minmax_index_for_temporal_columns))
    {
        /// An index of an attached definition may already hold the implicit index name.
        if (secondary_indices.has(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column.name))
            return;

        bool minmax_index_exists = false;

        for (const auto & index : secondary_indices)
        {
            if (index.column_names.front() == column.name && index.type == "minmax")
            {
                minmax_index_exists = true;
                break;
            }
        }

        if (!minmax_index_exists)
        {
            try
            {
                /// An index that cannot be built, e.g. over an ALIAS whose dictionary, `Join` table or function is gone, is not generated.
                auto index = createImplicitMinMaxIndexDescription(column.name, columns, escape_index_filenames, context);
                /// An index may not have an alias, and one inside the expression of an ALIAS column reaches the index with it.
                KeyDescription::checkNoAlias(index.expression_list_ast.get(), "INDEX " + index.name);
                /// An INSERT computes the index from its expression with `TreeRewriter` (`getCombinedIndicesExpression`), which does not
                /// accept the prefix of a flattened `Nested` column, e.g. `items` in `length(items)` over `items.sku` and `items.qty`,
                /// while the analysis of the index does. Such an index throws `UNKNOWN_IDENTIFIER` here and is not generated.
                {
                    auto expression_list = index.expression_list_ast->clone();
                    TreeRewriter(context).analyze(expression_list, columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()));
                }
                static const MergeTreeSettings default_settings;
                MergeTreeIndexFactory::instance().validate(index, false, default_settings);
                /// The index would hold the values before compression, which a lossy codec does not preserve.
                /// The codec of a column may not apply to its type in an intermediate state of an ALTER, e.g. after
                /// `ADD COLUMN e UInt64 CODEC(T64), MODIFY COLUMN e String, MODIFY COLUMN e UInt64`, where the codec is checked
                /// on the final state. Such a column throws `ILLEGAL_SYNTAX_FOR_CODEC_TYPE` here and gets no index in that state.
                if (!readsLossyColumn(index, columns))
                    secondary_indices.push_back(std::move(index));
            }
            catch (const Exception & e)
            {
                /// `UNKNOWN_IDENTIFIER`: an ALIAS that reads a subcolumn of another ALIAS, e.g. `b.v + 1` over
                /// `b ALIAS tuple(a)`, is not expanded to physical columns, and the index cannot be analyzed.
                if (e.code() != ErrorCodes::BAD_ARGUMENTS && e.code() != ErrorCodes::INCORRECT_QUERY
                    && e.code() != ErrorCodes::UNKNOWN_TABLE && e.code() != ErrorCodes::UNKNOWN_DATABASE
                    && e.code() != ErrorCodes::UNKNOWN_FUNCTION && e.code() != ErrorCodes::UNKNOWN_IDENTIFIER
                    && e.code() != ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT
                    && e.code() != ErrorCodes::NO_SUCH_COLUMN_IN_TABLE && e.code() != ErrorCodes::TYPE_MISMATCH
                    && e.code() != ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH
                    && e.code() != ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE)
                    throw;
            }
        }

    }
}

void StorageInMemoryMetadata::dropImplicitIndicesForColumn(const String & column_name)
{
    for (auto index_it = secondary_indices.begin(); index_it != secondary_indices.end();)
    {
        /// We check the index name rather than column_names because for ALIAS columns,
        /// the column_names contains the resolved underlying expression columns, not the alias name.
        /// For example, for `alias UInt64 ALIAS value>0`, the implicit index is named
        /// `auto_minmax_index_alias` but its column_names contains `["value"]`, not `["alias"]`.
        if (index_it->isImplicitlyCreated() && index_it->name == IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column_name)
            index_it = secondary_indices.erase(index_it);
        else
            ++index_it;
    }
}

void StorageInMemoryMetadata::dropImplicitIndicesOverLossyColumns()
{
    static const std::string_view implicit_index_prefix = IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX;
    for (auto index_it = secondary_indices.begin(); index_it != secondary_indices.end();)
    {
        /// Only the indices of the columns of the table: a virtual column has no codec.
        if (index_it->isImplicitlyCreated() && index_it->name.starts_with(implicit_index_prefix)
            && columns.has(index_it->name.substr(implicit_index_prefix.size())) && readsLossyColumn(*index_it, columns))
            index_it = secondary_indices.erase(index_it);
        else
            ++index_it;
    }
}

NameSet StorageInMemoryMetadata::getExpressionAliasesDependingOn(const NameSet & redefined_columns) const
{
    /// `bound` holds the formal parameters of the enclosing lambdas: `a` in `arrayMap(a -> a + 1, arr)`, `a.b` in
    /// `arrayMap(a -> a.b, arr)` and `` `a.b` `` in ``arrayMap(`a.b` -> `a.b` + 1, arr)`` are local to the lambda and do
    /// not reference the columns `a` and `a.b`. The components of the identifier are taken from the AST, not from its
    /// text, because a quoted name may contain a dot.
    const auto references_any = [this](const IAST & ast, const NameSet & names, const NameSet & bound, const auto & self) -> bool
    {
        if (const auto * identifier = ast.as<ASTIdentifier>())
        {
            const auto & name = identifier->name();
            if (!bound.empty()
                && (bound.contains(name) || (identifier->compound() && bound.contains(identifier->name_parts.front()))))
                return false;
            if (names.contains(name))
                return true;
            /// A column of the table with a dot in its name, such as a quoted `a.b`, is resolved as itself, not as a
            /// subcolumn of `a`.
            if (columns.has(name))
                return false;
            /// A subcolumn of the column, e.g. `b.size0`. The prefixes are tried from the longest one, and the first
            /// prefix that names a column of the table is the root of the subcolumn: `` `a.b`.v `` is a subcolumn of
            /// the column `a.b`, not of `a`. For a compound identifier the prefixes follow its components, because a
            /// quoted component may contain a dot.
            std::vector<String> prefixes;
            if (identifier->compound())
            {
                String prefix;
                for (size_t i = 0; i + 1 < identifier->name_parts.size(); ++i)
                {
                    if (i)
                        prefix += '.';
                    prefix += identifier->name_parts[i];
                    prefixes.push_back(prefix);
                }
            }
            else
            {
                for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
                    prefixes.push_back(name.substr(0, pos));
            }
            for (auto prefix_it = prefixes.rbegin(); prefix_it != prefixes.rend(); ++prefix_it)
            {
                if (names.contains(*prefix_it))
                    return true;
                if (columns.has(*prefix_it))
                    return false;
            }
            return false;
        }
        if (const auto * function = ast.as<ASTFunction>();
            function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        {
            NameSet body_bound = bound;
            for (const auto & parameter : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
                body_bound.insert(parameter);
            return self(*function->arguments->children[1], names, body_bound, self);
        }
        for (const auto & child : ast.children)
            if (self(*child, names, bound, self))
                return true;
        return false;
    };

    NameSet reached = redefined_columns;
    NameSet result;
    bool changed = true;
    while (changed)
    {
        changed = false;
        for (const auto & column : columns)
        {
            if (column.default_desc.kind != ColumnDefaultKind::Alias || !column.default_desc.expression
                || reached.contains(column.name))
                continue;

            if (references_any(*column.default_desc.expression, reached, {}, references_any))
            {
                /// A plain column reference has no implicit index of its own, but the expression
                /// aliases over it reach the redefined column through it.
                if (!column.default_desc.expression->as<ASTIdentifier>())
                    result.insert(column.name);
                reached.insert(column.name);
                changed = true;
            }
        }
    }
    return result;
}

void StorageInMemoryMetadata::addImplicitIndicesForVirtualColumns(ContextPtr context)
{
    auto add_for = [&](const String & column_name, bool enabled)
    {
        if (!enabled)
            return;

        if (secondary_indices.has(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column_name))
            return;

        for (const auto & index : secondary_indices)
            if (!index.column_names.empty() && index.column_names.front() == column_name && index.type == "minmax")
                return;

        /// A projection has these only when its query selects them.
        if (!columns.has(column_name) && !virtuals.has(column_name))
            return;

        const auto columns_to_analyze = columns.has(column_name) ? columns : virtuals.toColumnsDescription(VirtualsKind::All, VirtualsMaterializationPlace::All);

        auto index = createImplicitMinMaxIndexDescription(column_name, columns_to_analyze, escape_index_filenames, context);
        static const MergeTreeSettings default_settings;
        MergeTreeIndexFactory::instance().validate(index, false, default_settings);

        secondary_indices.push_back(std::move(index));
    };

    add_for(BlockNumberColumn::name, add_minmax_index_for_block_number_column);
    add_for(BlockOffsetColumn::name, add_minmax_index_for_block_offset_column);
}

void StorageInMemoryMetadata::dropImplicitIndicesForVirtualColumns()
{
    for (auto index_it = secondary_indices.begin(); index_it != secondary_indices.end();)
    {
        if (!index_it->isImplicitlyCreated() || index_it->type != "minmax" || index_it->column_names.size() != 1)
            ++index_it;
        else if (isVirtualColumn(index_it->column_names.front()))
            index_it = secondary_indices.erase(index_it);
        else
            ++index_it;
    }
}

std::shared_ptr<StorageInMemoryMetadata> StorageInMemoryMetadata::clone(std::shared_ptr<const StorageInMemoryMetadata> from)
{
    auto copy = std::make_shared<StorageInMemoryMetadata>(*from);
    copy->cloned_from = from;
    return copy;
}

StorageMetadataHandle::StorageMetadataHandle(std::shared_ptr<StorageInMemoryMetadata> metadata_)
    : metadata(std::move(metadata_))
{
}

StorageMetadataHandle::StorageMetadataHandle(std::shared_ptr<const StorageInMemoryMetadata> metadata_)
    : metadata(std::move(metadata_))
{
}

const StorageInMemoryMetadata * StorageMetadataHandle::operator->() const &
{
    return metadata.get();
}

const StorageInMemoryMetadata & StorageMetadataHandle::operator*() const &
{
    return *metadata;
}

StorageMetadataHandle::operator StorageMetadataPtr() const &
{
    return metadata;
}

StorageMetadataHandle::operator bool() const
{
    return metadata != nullptr;
}

bool StorageMetadataHandle::operator==(std::nullptr_t) const
{
    return metadata == nullptr;
}

}
