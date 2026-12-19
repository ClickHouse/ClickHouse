#include <Interpreters/Access/RowPolicyAlterColumns.h>

#include <Access/AccessControl.h>
#include <Access/RowPolicy.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <base/range.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int SYNTAX_ERROR;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_SLOW_PARSING;
}

namespace
{

/// if exists on a missing column is a no-op, clear column keeps the column
bool removesColumn(const AlterCommand & command)
{
    return !command.ignore
        && ((command.type == AlterCommand::DROP_COLUMN && !command.clear) || command.type == AlterCommand::RENAME_COLUMN);
}

/// the names a filter reads from its own table
void collectNames(const ASTPtr & ast, NameSet & names, NameSet parameters = {})
{
    /// a filter cannot be correlated or read its own table, so a subquery reads other tables
    if (ast->as<ASTSubquery>())
        return;

    /// an alias named like a column counts: prefer_column_name_to_alias binds the column
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (!parameters.contains(identifier->name_parts.front()))
            names.insert(identifier->name());
        return;
    }

    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
    {
        parameters.insert_range(RequiredSourceColumnsMatcher::extractNamesFromLambda(*function));
        collectNames(function->arguments->children[1], names, parameters);
        return;
    }

    for (const auto & child : ast->children)
        collectNames(child, names, parameters);
}

/// the storage columns a name reads: its column, or the children of a flattened nested group
Names storageColumns(const String & name, const ColumnsDescription & columns)
{
    if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
        return {column->getNameInStorage()};
    Names children;
    if (!name.contains('.'))
        for (const auto & child : columns.getNested(name))
            children.push_back(child.name);
    return children;
}

/// only the first binding counts, a later one would read another column
bool mentions(const String & name, const StorageID & table_id, const String & column, const ColumnsDescription & columns, const Names & created)
{
    /// a nested group that is not a column itself goes away with its children
    auto removed = [&](const String & storage_column)
    {
        return columns.has(column) ? storage_column == column : storage_column.starts_with(column + ".");
    };
    for (const auto & qualifier : {String(), table_id.table_name + ".", table_id.database_name + "." + table_id.table_name + "."})
    {
        if (!name.starts_with(qualifier))
            continue;
        const auto candidate = name.substr(qualifier.size());
        if (auto read = storageColumns(candidate, columns); !read.empty())
        {
            /// a column that the same alter creates under this name keeps it
            const bool kept = std::ranges::any_of(created, [&](const auto & column_name)
            {
                return column_name == column || column_name == candidate || column_name.starts_with(candidate + ".");
            });
            return !kept && std::ranges::all_of(read, removed);
        }
    }
    return false;
}

}

void checkRowPoliciesBeforeAlter(const StorageID & table_id, const ColumnsDescription & columns, const AlterCommands & commands, const ContextPtr & context)
{
    /// row policies are local to a server, so a replica must apply what its initiator already committed
    if (isSecondaryDDLReplay(context) || std::ranges::none_of(commands, removesColumn))
        return;

    Names created;
    for (const auto & command : commands)
        if (!command.ignore && (command.type == AlterCommand::ADD_COLUMN || command.type == AlterCommand::RENAME_COLUMN))
            created.push_back(command.type == AlterCommand::ADD_COLUMN ? command.column_name : command.rename_to);

    /// a nested column also creates the names of its elements
    for (const auto & command : commands)
        if (!command.ignore && command.type == AlterCommand::ADD_COLUMN && command.data_type && isNested(command.data_type))
            for (const auto & element : typeid_cast<const DataTypeNestedCustomName &>(*command.data_type->getCustomName()).getNames())
                created.push_back(Nested::concatenateName(command.column_name, element));

    const auto & access_control = context->getAccessControl();
    for (const auto & id : access_control.findAll<RowPolicy>())
    {
        auto policy = access_control.tryRead<RowPolicy>(id);
        if (!policy || policy->getDatabase() != table_id.database_name
            || (!policy->isForDatabase() && policy->getTableName() != table_id.table_name))
            continue;

        NameSet names;
        for (auto filter_type : collections::range(RowPolicyFilterType::MAX))
        {
            const auto & filter = policy->filters[static_cast<size_t>(filter_type)];
            if (filter.empty())
                continue;
            ASTPtr ast;
            try
            {
                ast = parseRowPolicyFilter(policy->getName(), filter_type, filter);
            }
            catch (const Exception & e)
            {
                /// a filter text that never parses lets no rows through, so no alter can change its rows
                if (e.code() != ErrorCodes::SYNTAX_ERROR && e.code() != ErrorCodes::TOO_DEEP_RECURSION
                    && e.code() != ErrorCodes::TOO_SLOW_PARSING)
                    throw;
                continue;
            }
            collectNames(ast, names);
        }

        for (const auto & command : commands)
        {
            if (!removesColumn(command)
                || std::ranges::none_of(names, [&](const auto & name) { return mentions(name, table_id, command.column_name, columns, created); }))
                continue;
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot {} column {}: row policy {} mentions it. Change or drop the policy first",
                command.type == AlterCommand::DROP_COLUMN ? "drop" : "rename", backQuote(command.column_name), policy->getFullName().toString());
        }
    }
}

void checkSelectBeforeAlter(const StorageID & table_id, const ColumnsDescription & columns, const AlterCommands & commands, const ContextPtr & context)
{
    /// the submitting replica ran the same commands as the user
    if (isSecondaryDDLReplay(context))
        return;

    Names names;
    /// a column that an earlier command of this alter adds holds no values yet
    NameSet added;
    for (const auto & command : commands)
    {
        if (command.ignore)
            continue;
        if (command.type == AlterCommand::ADD_COLUMN)
        {
            Names created{command.column_name};
            /// a nested column also creates the names of its elements
            if (command.data_type && isNested(command.data_type))
                for (const auto & element : typeid_cast<const DataTypeNestedCustomName &>(*command.data_type->getCustomName()).getNames())
                    created.push_back(Nested::concatenateName(command.column_name, element));
            for (auto & name : created)
                if (!columns.has(name))
                    added.insert(std::move(name));
        }
        else if (command.type == AlterCommand::RENAME_COLUMN)
        {
            if (added.erase(command.column_name))
                added.insert(command.rename_to);
            else
                names.push_back(command.column_name);
        }
        /// a conversion can move values between subcolumns, e.g. a cast through an unnamed tuple maps elements by position
        else if (command.type == AlterCommand::MODIFY_COLUMN && command.data_type && !command.add_enum_values
            && !added.contains(command.column_name))
        {
            if (const auto * column = columns.tryGet(command.column_name); !column || !column->type->equals(*command.data_type))
                names.push_back(command.column_name);
        }
    }

    if (!names.empty())
        context->checkAccess(
            AccessType::SELECT, table_id.database_name, table_id.table_name,
            columns.getColumnNamesForSelectAccessCheck(names, context, table_id));
}

}
