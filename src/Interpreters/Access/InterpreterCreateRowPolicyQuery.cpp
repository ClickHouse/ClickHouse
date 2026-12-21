#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterCreateRowPolicyQuery.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/ContextAccess.h>
#include <Access/RowPolicy.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/Resolve/IdentifierResolver.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Interpreters/replaceLegacyToTime.h>
#include <Parsers/Access/ASTCreateRowPolicyQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTRowPolicyName.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Planner/Utils.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <boost/range/algorithm/sort.hpp>

#include <map>


namespace DB
{

namespace Setting
{
    extern const SettingsBool use_legacy_to_time;
}

namespace ErrorCodes
{
}

namespace
{
    void updateRowPolicyFromQueryImpl(
        RowPolicy & policy,
        const ASTCreateRowPolicyQuery & query,
        const RowPolicyName & override_name,
        const std::optional<RolesOrUsersSet> & override_to_roles)
    {
        if (!override_name.empty())
            policy.setFullName(override_name);
        else if (!query.new_short_name.empty())
            policy.setShortName(query.new_short_name);
        else if (query.names->full_names.size() == 1)
            policy.setFullName(query.names->full_names.front());

        if (query.is_restrictive)
            policy.setRestrictive(*query.is_restrictive);

        for (const auto & [filter_type, filter] : query.filters)
            policy.filters[static_cast<size_t>(filter_type)] = filter ? filter->formatWithSecretsOneLine() : String{};

        if (override_to_roles)
            policy.to_roles = *override_to_roles;
        else if (query.roles)
            policy.to_roles = *query.roles;
    }

    bool isBuiltinFunctionName(const String & name)
    {
        return FunctionFactory::instance().hasNameOrAlias(name) || AggregateFunctionFactory::instance().hasNameOrAlias(name)
            || WindowFunctionFactory::instance().hasNameOrAlias(name);
    }

    struct FilterNames
    {
        std::vector<Strings> names;
        std::vector<Strings> names_outside_subqueries;
        bool calls_non_builtin_function = false;
        Strings function_name_identifiers;
    };

    void collectFilterNames(
        const ASTPtr & ast, const ContextPtr & context, FilterNames & data, NameSet parameters = {}, bool in_subquery = false)
    {
        if (ast->as<ASTSubquery>())
            in_subquery = true;

        const auto * function = ast->as<ASTFunction>();
        if (function && (function->isLambdaFunction() || isASTLambdaFunction(*function)))
        {
            parameters.insert_range(RequiredSourceColumnsMatcher::extractNamesFromLambda(*function));
            collectFilterNames(function->arguments->children[1], context, data, parameters, in_subquery);
            return;
        }

        if (ast->as<ASTTableIdentifier>())
            return;

        if (const auto * identifier = ast->as<ASTIdentifier>())
        {
            if (parameters.contains(identifier->name_parts.front()))
                return;
            data.names.push_back(identifier->name_parts);
            if (!in_subquery)
                data.names_outside_subqueries.push_back(identifier->name_parts);
            if (identifier->isShort() && UserDefinedSQLFunctionFactory::instance().has(identifier->name()))
                data.function_name_identifiers.push_back(identifier->name());
            return;
        }

        if (const auto * table_expression = ast->as<ASTTableExpression>())
        {
            for (const auto & child : table_expression->children)
            {
                if (child != table_expression->table_function)
                    collectFilterNames(child, context, data, parameters, in_subquery);
                else if (const auto & arguments = child->as<ASTFunction &>().arguments)
                    collectFilterNames(arguments, context, data, parameters, in_subquery);
            }
            return;
        }

        if (function)
        {
            auto as_function_name = [&](const ASTPtr & argument) -> const ASTIdentifier *
            {
                const auto * identifier = argument->as<ASTIdentifier>();
                if (identifier && identifier->isShort() && !parameters.contains(identifier->name())
                    && !isBuiltinFunctionName(identifier->name()))
                    return identifier;
                return nullptr;
            };

            ASTs arguments;
            if (function->arguments)
                arguments = function->arguments->children;

            if (function->isOperator() && function->name == "__compose")
            {
                for (const auto & argument : arguments)
                    if (const auto * identifier = as_function_name(argument))
                        data.function_name_identifiers.push_back(identifier->name());
            }
            else if (function->name != "exists" && !isBuiltinFunctionName(function->name))
            {
                data.calls_non_builtin_function = true;
            }
            else if (!arguments.empty())
            {
                if (const auto * identifier = as_function_name(arguments.front()))
                {
                    auto resolver = FunctionFactory::instance().tryGet(function->name, context);
                    if (resolver && resolver->isHigherOrderFunction())
                        data.function_name_identifiers.push_back(identifier->name());
                }
            }
        }

        for (const auto & child : ast->children)
            collectFilterNames(child, context, data, parameters, in_subquery);
    }

    /// The names an identifier can read in a reader's query, whatever its settings: the column or subcolumn it names, or the
    /// columns of a Nested group, also after any leading parts, which a query can use to name the table.
    void addNamesToCheck(
        const Strings & name_parts,
        const StorageInMemoryMetadata & metadata,
        const NamesAndTypesList & all_columns,
        NameSet & names_to_check)
    {
        const auto & columns = metadata.columns;
        String name;
        for (auto part = name_parts.rbegin(); part != name_parts.rend(); ++part)
        {
            name = name.empty() ? *part : *part + "." + name;

            if (metadata.virtuals.has(name) || columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
                names_to_check.insert(name);
            else
            {
                for (const auto & column : all_columns)
                    if (name.starts_with(column.name + "."))
                        names_to_check.insert(column.name);
            }

            for (const auto & column : all_columns)
                if (column.name.starts_with(name + "."))
                    names_to_check.insert(column.name);
        }
    }

    void checkAccessToAllColumnsOfPolicyTarget(const RowPolicyName & name, const ContextPtr & context)
    {
        if (name.table_name == RowPolicyName::ANY_TABLE_MARK)
            context->checkAccess(AccessType::SELECT, name.database);
        else
            context->checkAccess(AccessType::SELECT, name.database, name.table_name);
    }

    /// A policy that applies to its author shows them which rows its filter accepts, so the author needs `SELECT` on what
    /// the filter can read in any reader's query.
    void checkAccessToFilterColumns(const ASTPtr & filter, const RowPolicyName & name, const ContextPtr & context)
    {
        if (!filter || filter->as<ASTLiteral>())
            return;

        try
        {
            if (name.table_name == RowPolicyName::ANY_TABLE_MARK)
            {
                checkAccessToAllColumnsOfPolicyTarget(name, context);
                return;
            }

            if (context->getAccess()->isGranted(AccessType::SELECT, name.database, name.table_name))
                return;

            FilterNames names;
            collectFilterNames(filter, context, names);

            /// A read expands a SQL UDF as it is then, and any name that is no built-in function can be one later.
            StoragePtr storage;
            if (!names.calls_non_builtin_function)
                storage = DatabaseCatalog::instance().tryGetTable(StorageID(name.database, name.table_name), context);
            if (!storage)
            {
                checkAccessToAllColumnsOfPolicyTarget(name, context);
                return;
            }

            if (names.names.empty())
                return;

            auto metadata = storage->getInMemoryMetadataPtr(context, false);
            auto snapshot = storage->getStorageSnapshot(metadata, context);
            IdentifierResolver::checkAccessToTableMetadata(storage, storage->getStorageID(), snapshot, context);
            const auto & effective_metadata = *snapshot->metadata;
            const auto all_columns = effective_metadata.columns.getAll();

            for (const auto & function_name : names.function_name_identifiers)
            {
                NameSet column_names;
                addNamesToCheck({function_name}, effective_metadata, all_columns, column_names);
                if (column_names.empty())
                {
                    context->checkAccess(AccessType::SELECT, name.database, name.table_name);
                    return;
                }
            }

            /// A column of that name can be added later.
            for (const auto & name_parts : names.names_outside_subqueries)
            {
                NameSet column_names;
                addNamesToCheck(name_parts, effective_metadata, all_columns, column_names);
                if (column_names.empty())
                {
                    context->checkAccess(AccessType::SELECT, name.database, name.table_name);
                    return;
                }
            }

            NameSet names_to_check;
            for (const auto & name_parts : names.names)
                addNamesToCheck(name_parts, effective_metadata, all_columns, names_to_check);
            if (!names_to_check.empty())
                checkAccessRights(
                    storage, storage->getStorageID(), snapshot, Names(names_to_check.begin(), names_to_check.end()), context);
        }
        catch (Exception & e)
        {
            e.addMessage("while checking access to the columns that the filter of row policy {} reads", name.toString());
            throw;
        }
    }

    /// Checks the filter that the query applies to users: its `USING`, or the stored filter of a policy whose `TO` it changes.
    void checkAccessToFilterColumns(const ASTCreateRowPolicyQuery & query, const ContextPtr & context, bool throw_if_unresolved)
    {
        for (const auto & name : query.names->full_names)
        {
            /// The hosts apply the query to their own copies of the table and the policy without checking the user.
            auto check_access_for_hosts = [&]
            {
                try
                {
                    checkAccessToAllColumnsOfPolicyTarget(name, context);
                }
                catch (Exception & e)
                {
                    e.addMessage("while checking access to the columns that the filter of row policy {} reads", name.toString());
                    throw;
                }
            };

            if (!query.filters.empty())
            {
                /// Of several filters of one type, the policy keeps the last.
                std::map<RowPolicyFilterType, ASTPtr> effective_filters;
                for (const auto & [filter_type, filter] : query.filters)
                    effective_filters[filter_type] = filter;
                for (const auto & [filter_type, filter] : effective_filters)
                {
                    if (throw_if_unresolved && filter && !filter->as<ASTLiteral>())
                        check_access_for_hosts();
                    else
                        checkAccessToFilterColumns(filter, name, context);
                }
            }
            else if (query.alter && query.roles)
            {
                if (throw_if_unresolved)
                {
                    check_access_for_hosts();
                    continue;
                }
                auto policy = context->getAccessControl().tryRead<RowPolicy>(name.toString());
                if (!policy)
                    continue;
                constexpr auto filter_type = RowPolicyFilterType::SELECT_FILTER;
                const auto & stored_filter = policy->filters[static_cast<size_t>(filter_type)];
                if (!stored_filter.empty())
                    checkAccessToFilterColumns(parseRowPolicyFilter(name.toString(), filter_type, stored_filter), name, context);
            }
        }
    }
}


BlockIO InterpreterCreateRowPolicyQuery::execute()
{
    const auto updated_query_ptr = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    auto & query = updated_query_ptr->as<ASTCreateRowPolicyQuery &>();
    auto required_access = getRequiredAccess();

    /// Reject invalid filters on user-facing CREATE/ALTER only. Deserialization of persisted
    /// policies (ATTACH/replicated/restored) must not fail here; the query-time guard in
    /// ContextAccess::getRowPolicyFilter rejects such policies when they are actually used.
    for (const auto & [filter_type, filter] : query.filters)
        checkRowPolicyFilterExpression(filter);

    /// A filter is resolved again for every reader, so the spelling of `toTime` chosen by the settings of this query is written out.
    if (getContext()->getSettingsRef()[Setting::use_legacy_to_time])
        for (const auto & [filter_type, filter] : query.filters)
            if (filter)
                replaceLegacyToTime(*filter);

    /// Must be done before replication: a DDL worker resolves a bare table name in its own current database.
    query.replaceEmptyDatabase(getContext()->getCurrentDatabase());

    if (!query.cluster.empty())
    {
        query.replaceCurrentUserTag(getContext()->getUserName());
        required_access.replaceEmptyDatabase(getContext()->getCurrentDatabase());
        DDLQueryOnClusterParams params;
        params.access_to_check = std::move(required_access);
        params.additional_access_check
            = [captured_query_ptr = updated_query_ptr, context = getContext()](const String &, bool throw_if_unresolved)
        {
            checkAccessToFilterColumns(captured_query_ptr->as<const ASTCreateRowPolicyQuery &>(), context, throw_if_unresolved);
        };
        return executeDDLQueryOnCluster(updated_query_ptr, getContext(), params);
    }

    chassert(query.names->cluster.empty());
    auto & access_control = getContext()->getAccessControl();
    getContext()->checkAccess(required_access);
    checkAccessToFilterColumns(query, getContext(), /*throw_if_unresolved=*/ false);

    std::optional<RolesOrUsersSet> roles_from_query;
    if (query.roles)
    {
        roles_from_query = RolesOrUsersSet{*query.roles, access_control, getContext()->getUserID()};
        if (access_control.doesForbidSQLAccessEntitiesTargetingUsersConfig())
            roles_from_query->throwIfTargetingUsersFromUsersConfig(access_control);
    }

    IAccessStorage * storage = &access_control;
    MultipleAccessStorage::StoragePtr storage_ptr;

    if (!query.storage_name.empty())
    {
        storage_ptr = access_control.getStorageByName(query.storage_name);
        storage = storage_ptr.get();
    }

    Strings names = query.names->toStrings();
    if (query.alter)
    {
        auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
        {
            auto updated_policy = typeid_cast<std::shared_ptr<RowPolicy>>(entity->clone());
            updateRowPolicyFromQueryImpl(*updated_policy, query, {}, roles_from_query);
            return updated_policy;
        };
        if (query.if_exists)
        {
            auto ids = storage->find<RowPolicy>(names);
            /// The IDs are resolved in the requested storage, but the update goes through `AccessControl`,
            /// so a rename is checked against the names in the other storages too.
            access_control.tryUpdate(ids, update_func);
        }
        else
            access_control.update(storage->getIDs<RowPolicy>(names), update_func);
    }
    else
    {
        std::vector<AccessEntityPtr> new_policies;
        for (const auto & full_name : query.names->full_names)
        {
            auto new_policy = std::make_shared<RowPolicy>();
            updateRowPolicyFromQueryImpl(*new_policy, query, full_name, roles_from_query);
            new_policies.emplace_back(std::move(new_policy));
        }

        /// With a named storage, the check for a name collision in the other storages and the insertion
        /// are done under one lock in `AccessControl`, so that no concurrent statement takes the name in between.
        if (!query.storage_name.empty())
            access_control.insertInto(query.storage_name, new_policies, query.or_replace, !query.if_not_exists);
        else if (query.if_not_exists)
            access_control.tryInsert(new_policies);
        else if (query.or_replace)
            access_control.insertOrReplace(new_policies);
        else
            access_control.insert(new_policies);
    }

    return {};
}


void InterpreterCreateRowPolicyQuery::updateRowPolicyFromQuery(RowPolicy & policy, const ASTCreateRowPolicyQuery & query)
{
    updateRowPolicyFromQueryImpl(policy, query, {}, {});
}


AccessRightsElements InterpreterCreateRowPolicyQuery::getRequiredAccess() const
{
    const auto & query = query_ptr->as<const ASTCreateRowPolicyQuery &>();
    AccessRightsElements res;

    /// `CREATE ROW POLICY OR REPLACE` throws away an existing policy of the same name - including which
    /// roles it applies to - so it is a drop followed by a create and requires the privileges of both.
    /// `DROP ROW POLICY` is required whether or not the policy currently exists, mirroring `REPLACE
    /// TABLE`, so that the check does not reveal which policies exist either.
    AccessFlags access_type = query.alter ? AccessType::ALTER_ROW_POLICY : AccessType::CREATE_ROW_POLICY;
    if (query.or_replace)
        access_type |= AccessType::DROP_ROW_POLICY;

    for (const auto & row_policy_name : query.names->full_names)
        res.emplace_back(access_type, row_policy_name.database, row_policy_name.table_name);
    return res;
}

void registerInterpreterCreateRowPolicyQuery(InterpreterFactory & factory);
void registerInterpreterCreateRowPolicyQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateRowPolicyQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateRowPolicyQuery", create_fn);
}

}
