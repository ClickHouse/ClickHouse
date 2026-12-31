#include <Interpreters/Access/RowPolicyAlterColumns.h>

#include <Access/AccessControl.h>
#include <Access/RowPolicy.h>
#include <Common/quoteString.h>
#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/StorageID.h>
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

/// the storage columns a name reads: its column, or the arrays `name.<rest>`, which the analyzer reads as one `Nested`
/// a `<rest>` with dots counts only with analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested
Names storageColumns(const String & name, const ColumnsDescription & columns, bool allow_compound)
{
    if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, name))
        return {column->getNameInStorage()};
    /// the description does not have the subcolumns of an ALIAS column
    for (auto dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
        if (auto column = columns.tryGetColumn(GetColumnsOptions::Aliases, name.substr(0, dot)); column && column->type->hasSubcolumn(name.substr(dot + 1)))
            return {column->name};
    if (name.contains('.'))
        return {};
    Names arrays;
    const auto prefix = name + ".";
    for (const auto & column : columns)
        if (column.name.starts_with(prefix) && isArray(column.type) && column.default_desc.kind != ColumnDefaultKind::Ephemeral
            && (allow_compound || column.name.find('.', prefix.size()) == String::npos))
            arrays.push_back(column.name);
    return arrays;
}

/// the storage columns a name binds or reads before the alter, if it loses them and reads no new column after it
Names lostColumns(
    const String & name, const StorageID & table_id, const ColumnsDescription & before, const ColumnsDescription & after, bool allow_compound)
{
    for (const auto & qualifier : {String(), table_id.table_name + ".", table_id.database_name + "." + table_id.table_name + "."})
    {
        if (!name.starts_with(qualifier))
            continue;
        const auto candidate = name.substr(qualifier.size());
        /// also an EPHEMERAL column, which the policy names but does not read
        if (before.has(candidate) && !after.has(candidate))
            return {candidate};
        /// only the first binding counts, a later one would read another column
        if (auto read = storageColumns(candidate, before, allow_compound); !read.empty())
        {
            /// a column that was hidden behind the name before the alter does not keep it
            const bool kept = std::ranges::any_of(storageColumns(candidate, after, allow_compound), [&](const auto & column)
            {
                return std::ranges::contains(read, column) || !before.has(column);
            });
            return kept ? Names{} : read;
        }
    }
    return {};
}

}

void checkRowPoliciesBeforeAlter(
    const StorageID & table_id,
    const ColumnsDescription & columns,
    const AlterCommands & commands,
    const ContextPtr & context,
    bool share_nested_offsets)
{
    /// row policies are local to a server, so a replica must apply what its initiator already committed
    if (isSecondaryDDLReplay(context) || std::ranges::none_of(commands, removesColumn))
        return;

    auto columns_after = columns;
    for (const auto & command : commands)
        command.applyToColumns(columns_after, context, share_nested_offsets);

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

        /// the session that reads the table chooses the setting, so the policy must keep its columns with both values
        NameSet lost;
        for (const auto & name : names)
            for (bool allow_compound : {true, false})
                lost.insert_range(lostColumns(name, table_id, columns, columns_after, allow_compound));

        for (const auto & command : commands)
        {
            if (!removesColumn(command) || !lost.contains(command.column_name))
                continue;
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot {} column {}: row policy {} mentions it. Change or drop the policy first",
                command.type == AlterCommand::DROP_COLUMN ? "drop" : "rename", backQuote(command.getColumnNameInQuery()), policy->getFullName().toString());
        }
    }
}

}
