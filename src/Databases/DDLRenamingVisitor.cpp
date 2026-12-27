#include <Poco/Util/AbstractConfiguration.h>
#include <Databases/DDLRenamingVisitor.h>
#include <Dictionaries/getDictionaryConfigurationFromAST.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/misc.h>
#include <Common/isLocalAddress.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/quoteString.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Poco/Net/NetException.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int WRONG_DDL_RENAMING_SETTINGS;
}

namespace
{
    /// CREATE TABLE or CREATE DICTIONARY or CREATE VIEW or CREATE TEMPORARY TABLE or CREATE DATABASE query.
    void visitCreateQuery(ASTCreateQuery & create, const DDLRenamingVisitor::Data & data)
    {
        if (create.isTemporary())
        {
            /// CREATE TEMPORARY TABLE
            String table_name = create.getTable();
            QualifiedTableName full_table_name{DatabaseCatalog::TEMPORARY_DATABASE, table_name};
            const auto & new_table_name = data.renaming_map.getNewTableName(full_table_name);
            if (new_table_name != full_table_name)
            {
                create.setTable(new_table_name.table);
                if (new_table_name.database != DatabaseCatalog::TEMPORARY_DATABASE)
                {
                    create.setIsTemporary(false);
                    create.setDatabase(new_table_name.database);
                }
            }
        }
        else if (create.table)
        {
            /// CREATE TABLE or CREATE DICTIONARY or CREATE VIEW
            QualifiedTableName full_name;
            full_name.table = create.getTable();
            full_name.database = create.getDatabase();

            if (!full_name.database.empty() && !full_name.table.empty())
            {
                auto new_table_name = data.renaming_map.getNewTableName(full_name);
                if (new_table_name != full_name)
                {
                    create.setTable(new_table_name.table);
                    if (new_table_name.database == DatabaseCatalog::TEMPORARY_DATABASE)
                    {
                        create.setIsTemporary(true);
                        create.setDatabase("");
                    }
                    else
                    {
                        create.setDatabase(new_table_name.database);
                    }
                }
            }
        }
        else if (create.database)
        {
            /// CREATE DATABASE
            String database_name = create.getDatabase();
            if (!database_name.empty())
            {
                String new_database_name = data.renaming_map.getNewDatabaseName(database_name);
                create.setDatabase(new_database_name);
            }
        }

        QualifiedTableName as_table{create.as_database, create.as_table};
        if (!as_table.table.empty() && !as_table.database.empty())
        {
            auto as_table_new = data.renaming_map.getNewTableName(as_table);
            create.as_database = as_table_new.database;
            create.as_table = as_table_new.table;
        }

        if (create.targets)
        {
            for (auto & target : create.targets->targets)
            {
                auto & table_id = target.table_id;
                if (!table_id.database_name.empty() && !table_id.table_name.empty())
                {
                    QualifiedTableName target_name{table_id.database_name, table_id.table_name};
                    auto new_target_name = data.renaming_map.getNewTableName(target_name);
                    if (new_target_name != target_name)
                        table_id = StorageID{new_target_name.database, new_target_name.table};
                }
            }
        }
    }

    /// ASTTableExpression represents a reference to a table in SELECT query.
    /// DDLRenamingVisitor should handle ASTTableExpression because some CREATE queries can contain SELECT queries after AS (e.g. CREATE VIEW).
    /// We'll try to replace database and table name.
    void visitTableExpression(ASTTableExpression & expr, const DDLRenamingVisitor::Data & data)
    {
        if (!expr.database_and_table_name)
            return;

        ASTIdentifier * identifier = dynamic_cast<ASTIdentifier *>(expr.database_and_table_name.get());
        if (!identifier)
            return;

        auto table_identifier = identifier->createTable();
        if (!table_identifier)
            return;

        QualifiedTableName qualified_name{table_identifier->getDatabaseName(), table_identifier->shortName()};
        if (qualified_name.table.empty() || qualified_name.database.empty())
            return;

        auto new_qualified_name = data.renaming_map.getNewTableName(qualified_name);
        if (new_qualified_name == qualified_name)
            return;

        /// A table reference carries state besides its name, notably the alias the surrounding query
        /// refers to, so rename it in place instead of substituting a newly built node.
        if (auto * table_reference = expr.database_and_table_name->as<ASTTableIdentifier>())
        {
            table_reference->resetTable(new_qualified_name.database, new_qualified_name.table);
            return;
        }

        /// `database_and_table_name` is registered as a child, so appending the renamed identifier
        /// would leave the pre-rename one behind next to it. `replace` swaps both slots at once.
        expr.replace(
            expr.database_and_table_name,
            make_intrusive<ASTTableIdentifier>(new_qualified_name.database, new_qualified_name.table));
    }

    /// `REFRESH ... DEPENDS ON db.tbl` names other tables, so the dependency list is a table reference
    /// like any other. The refresh scheduler keys its dependency graph on these full names, so a
    /// dependency naming the pre-rename database occupies a different graph slot than the renamed table.
    void visitRefreshStrategy(ASTRefreshStrategy & refresh, const DDLRenamingVisitor::Data & data)
    {
        if (!refresh.dependencies)
            return;

        for (auto & child : refresh.dependencies->children)
        {
            const auto * identifier = child ? child->as<ASTTableIdentifier>() : nullptr;
            /// A parameterized name is only known when the view is called, so it has no name to rename.
            if (!identifier || identifier->isParam())
                continue;

            QualifiedTableName qualified_name{identifier->getDatabaseName(), identifier->getTableName()};
            if (qualified_name.database.empty() || qualified_name.table.empty())
                continue;

            auto new_qualified_name = data.renaming_map.getNewTableName(qualified_name);
            if (new_qualified_name == qualified_name)
                continue;

            child = make_intrusive<ASTTableIdentifier>(new_qualified_name.database, new_qualified_name.table);
        }
    }

    /// ASTDictionary keeps a dictionary definition, for example
    /// PRIMARY KEY key_column1, key_column2
    /// SOURCE(CLICKHOUSE(host '127.0.0.1' port 9000 user 'default' password '' db 'default' table 'ids' where 'id=10' query 'SELECT id, value_1, value_2 FROM default.ids'))
    /// LAYOUT ... LIFETIME ... RANGE ...
    ///
    /// We'll try to replace database and table name in SOURCE if the specified `host` is local.
    /// TODO: Probably we could try to replace database and table name in `query` too.
    void visitDictionaryDef(ASTDictionary & dictionary, const DDLRenamingVisitor::Data & data)
    {
        if (!dictionary.source || dictionary.source->name != "clickhouse" || !dictionary.source->elements)
            return;

        auto config = getDictionaryConfigurationFromAST(data.create_query->as<ASTCreateQuery &>(), data.global_context);
        auto info = getInfoIfClickHouseDictionarySource(config, data.global_context);
        if (!info || !info->is_local || info->table_name.table.empty())
            return;

        auto * source_list = dictionary.source->elements->as<ASTExpressionList>();
        if (!source_list)
            return;

        auto & source_elements = source_list->children;

        Field * database_name_field = nullptr;
        Field * table_name_field = nullptr;

        for (const auto & source_element : source_elements)
        {
            if (!source_element)
                continue;

            auto * pair = source_element->as<ASTPair>();
            if (!pair || !pair->second)
                continue;

            auto * literal = pair->second->as<ASTLiteral>();
            if (!literal)
                continue;

            if (literal->value.getType() == Field::Types::String)
            {
                if (pair->first == "db")
                    database_name_field = &literal->value;
                else if (pair->first == "table")
                    table_name_field = &literal->value;
            }
        }

        if (database_name_field && table_name_field)
        {
            QualifiedTableName qualified_name{database_name_field->safeGet<String>(), table_name_field->safeGet<String>()};
            if (!qualified_name.database.empty() && !qualified_name.table.empty())
            {
                auto new_qualified_name = data.renaming_map.getNewTableName(qualified_name);
                if (new_qualified_name != qualified_name)
                {
                    *database_name_field = new_qualified_name.database;
                    *table_name_field = new_qualified_name.table;
                }
            }
        }
    }

    /// Replaces a qualified table name in a specified function's argument.
    /// It can be either a string or an identifier with a dot in the middle.
    void replaceTableNameInArgument(const ASTFunction & function, const DDLRenamingVisitor::Data & data, size_t arg_idx)
    {
        /// Just ignore incorrect arguments, proper exception will be thrown later
        if (!function.arguments || function.arguments->children.size() <= arg_idx)
            return;

        auto & arg = function.arguments->as<ASTExpressionList>()->children[arg_idx];
        if (auto * literal = arg->as<ASTLiteral>())
        {
            if (literal->value.getType() != Field::Types::String)
                return;

            auto maybe_qualified_name = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
            /// Just return if name if invalid
            if (!maybe_qualified_name || maybe_qualified_name->database.empty() || maybe_qualified_name->table.empty())
                return;

            auto new_qualified_name = data.renaming_map.getNewTableName(*maybe_qualified_name);
            literal->value = new_qualified_name.getFullName();
            return;
        }

        if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(arg.get()))
        {
            /// ASTIdentifier or ASTTableIdentifier
            auto table_identifier = identifier->createTable();
            /// Just return if table identified is invalid
            if (!table_identifier)
                return;

            QualifiedTableName qualified_name{table_identifier->getDatabaseName(), table_identifier->shortName()};
            if (qualified_name.database.empty() || qualified_name.table.empty())
                return;

            auto new_qualified_name = data.renaming_map.getNewTableName(qualified_name);
            arg = make_intrusive<ASTTableIdentifier>(new_qualified_name.database, new_qualified_name.table);
            return;
        }
    }

    /// Throws if a qualified table name in a specified function's argument would be renamed.
    /// It is used for an argument which cannot be renamed consistently with the other arguments:
    /// keeping it as is would silently keep it bound to the source database.
    void throwIfTableNameInArgumentIsRenamed(const ASTFunction & function, const DDLRenamingVisitor::Data & data, size_t arg_idx)
    {
        if (!function.arguments || function.arguments->children.size() <= arg_idx)
            return;

        const auto & arg = function.arguments->as<ASTExpressionList>()->children[arg_idx];
        std::optional<QualifiedTableName> qualified_name;
        if (const auto * literal = arg->as<ASTLiteral>())
        {
            if (literal->value.getType() == Field::Types::String)
                qualified_name = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
        }
        else if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(arg.get()))
        {
            if (auto table_identifier = identifier->createTable())
                qualified_name = QualifiedTableName{table_identifier->getDatabaseName(), table_identifier->shortName()};
        }

        if (!qualified_name || qualified_name->database.empty() || qualified_name->table.empty())
            return;

        auto new_qualified_name = data.renaming_map.getNewTableName(*qualified_name);
        if (new_qualified_name != *qualified_name)
            throw Exception(
                ErrorCodes::WRONG_DDL_RENAMING_SETTINGS,
                "Cannot rename table {} in the arguments of the table engine {} to {}: "
                "the database argument of this engine is not a plain database name, so it cannot be renamed consistently",
                qualified_name->getFullName(), function.name, new_qualified_name.getFullName());
    }

    /// Throws if the `table_to_write` of a `Merge` table with a plain database name is renamed individually, and not
    /// only together with its database (`RESTORE TABLE db.t AS other_db.t`, or a table renamed within its database).
    /// The database argument of `Merge` follows only the renaming of the whole database, so the restored table would
    /// keep writing into the source table (an unqualified name), or would write into a table in another database than
    /// the one it reads from (a qualified name).
    void throwIfTableToWriteIsRenamedIndividually(const ASTFunction & function, const DDLRenamingVisitor::Data & data, const String & database_name)
    {
        if (!function.arguments || function.arguments->children.size() <= 2)
            return;

        const auto & arg = function.arguments->children[2];
        std::optional<QualifiedTableName> qualified_name;
        if (const auto * literal = arg->as<ASTLiteral>())
        {
            if (literal->value.getType() == Field::Types::String)
                qualified_name = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
        }
        else if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(arg.get()))
        {
            if (identifier->full_name == "auto")
                return;
            if (auto table_identifier = identifier->createTable())
                qualified_name = QualifiedTableName{table_identifier->getDatabaseName(), table_identifier->shortName()};
        }

        if (!qualified_name || qualified_name->table.empty())
            return;
        if (qualified_name->database.empty())
            qualified_name->database = database_name;

        auto new_qualified_name = data.renaming_map.getNewTableName(*qualified_name);
        QualifiedTableName renamed_with_database{data.renaming_map.getNewDatabaseName(qualified_name->database), qualified_name->table};
        if (new_qualified_name != renamed_with_database)
            throw Exception(
                ErrorCodes::WRONG_DDL_RENAMING_SETTINGS,
                "Cannot rename table {} to {}: it is the table to write of the table engine {}, "
                "whose database argument is renamed only together with the whole database",
                qualified_name->getFullName(), new_qualified_name.getFullName(), function.name);
    }

    /// Throws if the `table_to_write` of a `Merge` table is `auto`, its database argument is not a plain database name
    /// (that is, it is `REGEXP(...)`, which is not renamed), and that argument may match a database which is renamed,
    /// or from which a table is renamed into another database.
    /// Keeping it as is would make the renamed table choose a table to write in the source database.
    void throwIfAutoTableToWriteMayMatchRenamedDatabase(const ASTFunction & function, const DDLRenamingVisitor::Data & data)
    {
        if (!function.arguments || function.arguments->children.size() <= 2)
            return;

        const auto & args = function.arguments->children;
        const auto * table_to_write = args[2]->as<ASTIdentifier>();
        if (!table_to_write || table_to_write->full_name != "auto")
            return;

        auto renamed_databases = data.renaming_map.getDatabasesMovedFrom();
        if (renamed_databases.empty())
            return;

        /// An argument other than `REGEXP` with a string literal is not analyzed: assume it may match any database.
        std::optional<OptimizedRegularExpression> database_regexp;
        if (const auto * regexp_function = args[0]->as<ASTFunction>();
            regexp_function && regexp_function->name == "REGEXP" && regexp_function->arguments
            && regexp_function->arguments->children.size() == 1)
        {
            if (const auto * literal = regexp_function->arguments->children[0]->as<ASTLiteral>();
                literal && literal->value.getType() == Field::Types::String)
                database_regexp.emplace(literal->value.safeGet<String>());
        }

        for (const auto & database : renamed_databases)
        {
            if (!database_regexp || database_regexp->match(database))
                throw Exception(
                    ErrorCodes::WRONG_DDL_RENAMING_SETTINGS,
                    "Cannot move tables from database {} for the table engine {} with the table to write `auto`: "
                    "the database argument of this engine is not a plain database name, so it cannot be renamed consistently",
                    backQuoteIfNeed(database), function.name);
        }
    }

    /// Replaces a qualified database name in a specified function's argument.
    void replaceDatabaseNameInArguments(const ASTFunction & function, const DDLRenamingVisitor::Data & data, size_t arg_idx)
    {
        /// Just ignore incorrect arguments, proper exception will be thrown later
        if (!function.arguments || function.arguments->children.size() <= arg_idx)
            return;

        auto & arg = function.arguments->as<ASTExpressionList>()->children[arg_idx];
        auto * literal = arg->as<ASTLiteral>();
        if (!literal || (literal->value.getType() != Field::Types::String))
            return;

        auto database_name = literal->value.safeGet<String>();
        if (database_name.empty())
            return;

        auto new_database_name = data.renaming_map.getNewDatabaseName(database_name);
        literal->value = new_database_name;
    }

    void visitTableEngine(ASTStorage & storage, const DDLRenamingVisitor::Data & data)
    {
        if (!storage.engine)
            return;

        if (storage.engine->name == "Dictionary")
        {
            /// Syntax: CREATE TABLE table_name(<fields>) engine = Dictionary('dictionary_name')
            /// We'll try to replace the dictionary name.
            replaceTableNameInArgument(*storage.engine, data, 0);
        }
        else if (storage.engine->name == "Merge")
        {
            /// Syntax: CREATE TABLE ... Engine=Merge(db_name, tables_regexp[, table_to_write])
            /// We'll try to replace the database name but we can do nothing to 'tables_regexp'.
            /// A qualified 'table_to_write' must follow the renamed database, otherwise it no longer matches 'db_name'.
            /// It is renamed only together with a plain 'db_name' literal: a 'REGEXP(...)' is not renamed,
            /// so renaming 'table_to_write' would make it stop matching the regular expression,
            /// and keeping it would make the renamed table write into the source database: refuse such a renaming.
            /// For the same reason, 'auto' with a 'REGEXP(...)' matching a renamed database is refused.
            /// A 'table_to_write' renamed individually, not together with its database, is refused as well,
            /// because 'db_name' does not follow such a renaming.
            /// An unqualified name and 'auto' are otherwise left as is.
            const auto & engine_args = storage.engine->arguments;
            const auto * db_name_literal = engine_args && !engine_args->children.empty()
                ? engine_args->children[0]->as<ASTLiteral>() : nullptr;
            bool db_name_is_plain_literal = db_name_literal && db_name_literal->value.getType() == Field::Types::String;

            if (!db_name_is_plain_literal)
            {
                throwIfTableNameInArgumentIsRenamed(*storage.engine, data, 2);
                throwIfAutoTableToWriteMayMatchRenamedDatabase(*storage.engine, data);
            }

            else
            {
                throwIfTableToWriteIsRenamedIndividually(*storage.engine, data, db_name_literal->value.safeGet<String>());
            }

            replaceDatabaseNameInArguments(*storage.engine, data, 0);
            if (db_name_is_plain_literal)
                replaceTableNameInArgument(*storage.engine, data, 2);
        }
        else if (storage.engine->name == "Overlay" && storage.engine->arguments)
        {
            /// Syntax: CREATE DATABASE ... ENGINE = Overlay(db_name, ...): every argument is a source database.
            for (size_t i = 0; i < storage.engine->arguments->children.size(); ++i)
            {
                auto & arg = storage.engine->arguments->children[i];
                if (const auto * identifier = arg->as<ASTIdentifier>(); identifier && !identifier->compound())
                {
                    if (auto new_name = data.renaming_map.getNewDatabaseName(identifier->name()); new_name != identifier->name())
                        arg = make_intrusive<ASTLiteral>(new_name);
                }
                else
                    replaceDatabaseNameInArguments(*storage.engine, data, i);
            }
        }
    }

    void visitFunction(const ASTFunction & function, const DDLRenamingVisitor::Data & data)
    {
        if (functionIsJoinGet(function.name) || functionIsDictGet(function.name))
        {
            replaceTableNameInArgument(function, data, 0);
        }
        else if (Poco::toLower(function.name) == "in")
        {
            replaceTableNameInArgument(function, data, 1);
        }
        else if (function.name == "merge")
        {
            /// Syntax: merge('db_name', 'tables_regexp')
            /// We'll try to replace the database name but we can do nothing to 'tables_regexp'.
            replaceDatabaseNameInArguments(function, data, 0);
        }
    }
}

void DDLRenamingVisitor::visit(ASTPtr ast, const Data & data)
{
    if (auto * create = ast->as<ASTCreateQuery>())
        visitCreateQuery(*create, data);
    else if (auto * expr = ast->as<ASTTableExpression>())
        visitTableExpression(*expr, data);
    else if (auto * refresh = ast->as<ASTRefreshStrategy>())
        visitRefreshStrategy(*refresh, data);
    else if (auto * function = ast->as<ASTFunction>())
        visitFunction(*function, data);
    else if (auto * dictionary = ast->as<ASTDictionary>())
        visitDictionaryDef(*dictionary, data);
    else if (auto * storage = ast->as<ASTStorage>())
        visitTableEngine(*storage, data);
}

bool DDLRenamingVisitor::needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }


void DDLRenamingMap::setNewTableName(const QualifiedTableName & old_table_name, const QualifiedTableName & new_table_name)
{
    if (old_table_name.table.empty() || old_table_name.database.empty() || new_table_name.table.empty() || new_table_name.database.empty())
        throw Exception(ErrorCodes::WRONG_DDL_RENAMING_SETTINGS, "Empty names are not allowed");

    auto it = old_to_new_table_names.find(old_table_name);
    if ((it != old_to_new_table_names.end()))
    {
        if (it->second == new_table_name)
            return;
        throw Exception(
            ErrorCodes::WRONG_DDL_RENAMING_SETTINGS,
            "Wrong renaming: it's specified that table {} should be renamed to {} and to {} at the same time",
            old_table_name.getFullName(),
            it->second.getFullName(),
            new_table_name.getFullName());
    }
    old_to_new_table_names[old_table_name] = new_table_name;
}

void DDLRenamingMap::setNewDatabaseName(const String & old_database_name, const String & new_database_name)
{
    if (old_database_name.empty() || new_database_name.empty())
        throw Exception(ErrorCodes::WRONG_DDL_RENAMING_SETTINGS, "Empty names are not allowed");

    auto it = old_to_new_database_names.find(old_database_name);
    if ((it != old_to_new_database_names.end()))
    {
        if (it->second == new_database_name)
            return;
        throw Exception(ErrorCodes::WRONG_DDL_RENAMING_SETTINGS,
                        "Wrong renaming: it's specified that database {} should be renamed "
                        "to {} and to {} at the same time",
                        backQuoteIfNeed(old_database_name), backQuoteIfNeed(it->second),
                        backQuoteIfNeed(new_database_name));
    }
    old_to_new_database_names[old_database_name] = new_database_name;
}


String DDLRenamingMap::getNewDatabaseName(const String & old_database_name) const
{
    auto it = old_to_new_database_names.find(old_database_name);
    if (it != old_to_new_database_names.end())
        return it->second;
    return old_database_name;
}

std::vector<String> DDLRenamingMap::getDatabasesMovedFrom() const
{
    std::vector<String> res;
    for (const auto & [old_name, new_name] : old_to_new_database_names)
        if (old_name != new_name)
            res.push_back(old_name);
    /// `RESTORE TABLE db.t AS other_db.t` is recorded only in the map of the table names.
    for (const auto & [old_name, new_name] : old_to_new_table_names)
        if (old_name.database != new_name.database)
            res.push_back(old_name.database);
    return res;
}

QualifiedTableName DDLRenamingMap::getNewTableName(const QualifiedTableName & old_table_name) const
{
    auto it = old_to_new_table_names.find(old_table_name);
    if (it != old_to_new_table_names.end())
        return it->second;
    return {getNewDatabaseName(old_table_name.database), old_table_name.table};
}


void renameDatabaseAndTableNameInCreateQuery(ASTPtr ast, const DDLRenamingMap & renaming_map, const ContextPtr & global_context)
{
    DDLRenamingVisitor::Data data{ast, renaming_map, global_context};
    DDLRenamingVisitor::Visitor{data}.visit(ast);
}

}
