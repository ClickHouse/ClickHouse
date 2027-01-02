#include "config.h"
#include <Access/Common/AccessFlags.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Common/Exception.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageLoop.h>
#include <Storages/StorageProxy.h>
#include <TableFunctions/registerTableFunctions.h>
#include <Databases/IDatabase.h>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
        extern const int ILLEGAL_TYPE_OF_ARGUMENT;
        extern const int UNKNOWN_TABLE;
        extern const int ACCESS_DENIED;
    }
    namespace
    {
        /// The database (empty if there is none) and the table of `loop(table)` or `loop(database.table)`.
        /// A name quoted as a whole is split at its dot too.
        std::pair<String, String> splitTableName(const String & name)
        {
            const size_t dot_pos = name.find('.');
            if (dot_pos == String::npos)
                return {"", name};
            if (name.find('.', dot_pos + 1) != String::npos)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "There are more than one dot");
            return {name.substr(0, dot_pos), name.substr(dot_pos + 1)};
        }

        class TableFunctionLoop : public ITableFunction
        {
        public:
            static constexpr auto name = "loop";
            std::string getName() const override { return name; }
            bool canBeUsedToCreateTable() const override { return false; }

            /// The database and the table of `loop(database, table)` are evaluated when it is parsed. In the target of a
            /// table defined by `remote`, the access to the table they name is checked for the user who defines the table,
            /// and the table is read later with other credentials, so the definition keeps their values: a computed name
            /// could name another table then. A table function in `loop(f(...))` is evaluated by the caller.
            void evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const override
            {
                if (!ast_function.arguments)
                    return;
                auto & args = ast_function.arguments->children;
                if (args.size() == 1)
                {
                    /// The caller takes an identifier of one part for a table of the current database.
                    const auto * identifier = args[0]->as<ASTIdentifier>();
                    if (!identifier || !identifier->isShort() || !identifier->name().contains('.'))
                        return;
                    const auto [database_name, table_name] = splitTableName(identifier->name());
                    args = {make_intrusive<ASTLiteral>(database_name), make_intrusive<ASTLiteral>(table_name)};
                }
                if (args.size() != 2)
                    return;
                args[0] = evaluateConstantExpressionForDatabaseName(args[0], context);
                args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(args[1], context);
            }
        private:
            StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const String & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;
            const char * getStorageEngineName() const override { return "Loop"; }
            ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
            void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

            // save the inner table function AST
            ASTPtr inner_table_function_ast;
            // save database and table
            std::string loop_database_name;
            std::string loop_table_name;
        };

        /// Otherwise a data lake table reports the schema of the snapshot pinned by its last direct query.
        /// An `Alias` whose target was dropped reports no columns instead, so it is not refreshed.
        void refreshExternalMetadata(const StoragePtr & storage, const ContextPtr & context)
        {
            if (const auto * alias = storage->as<StorageAlias>(); alias && !alias->tryGetTargetTable())
                return;
            resolveStorageProxyLoading(storage)->updateExternalDynamicMetadataIfExists(context);
        }

    }

    void TableFunctionLoop::parseArguments(const ASTPtr & ast_function, ContextPtr context)
    {
        const auto & args_func = ast_function->as<ASTFunction &>();

        if (!args_func.arguments)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function 'loop' must have arguments.");

        auto & args = args_func.arguments->children;
        if (args.empty())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "No arguments provided for table function 'loop'");

        if (args.size() == 1)
        {
            if (const auto * id = args[0]->as<ASTIdentifier>())
            {
                std::tie(loop_database_name, loop_table_name) = splitTableName(id->name());
            }
            else if (const auto * /*func*/ _ = args[0]->as<ASTFunction>())
            {
                inner_table_function_ast = args[0];
            }
            else
            {
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Expected identifier or function for argument 1 of function 'loop', got {}", args[0]->getID());
            }
        }
            // loop(database, table)
        else if (args.size() == 2)
        {
            args[0] = evaluateConstantExpressionForDatabaseName(args[0], context);
            args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(args[1], context);

            loop_database_name = checkAndGetLiteralArgument<String>(args[0], "database");
            loop_table_name = checkAndGetLiteralArgument<String>(args[1], "table");
        }
        else
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function 'loop' must have 1 or 2 arguments.");
        }
    }

    ColumnsDescription TableFunctionLoop::getActualTableStructure(ContextPtr context, bool is_insert_query) const
    {
        if (inner_table_function_ast)
        {
            auto inner_table_function = TableFunctionFactory::instance().get(inner_table_function_ast, context);
            /// Enforce the inner function's source access (as execute() does), not the raw structure.
            return inner_table_function->getActualTableStructureWithAccess(context, is_insert_query);
        }

        String database_name = loop_database_name;
        if (database_name.empty())
            database_name = context->getCurrentDatabase();

        /// Reading the schema requires SHOW COLUMNS, same as a direct DESCRIBE of the table.
        context->checkAccess(AccessType::SHOW_COLUMNS, database_name, loop_table_name);

        auto database = DatabaseCatalog::instance().getDatabase(database_name);
        auto storage = database->tryGetTable(loop_table_name, context);
        if (!storage)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table '{}' not found in database '{}'", loop_table_name, database_name);

        StorageAlias::checkTargetGrantedIfAlias(storage, context, AccessType::SHOW_COLUMNS, StorageID{database_name, loop_table_name});

        refreshExternalMetadata(storage, context);
        auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        return metadata_snapshot->getColumns();
    }

    StoragePtr TableFunctionLoop::executeImpl(
            const ASTPtr & /*ast_function*/,
            ContextPtr context,
            const std::string & table_name,
            ColumnsDescription cached_columns,
            bool is_insert_query) const
    {
        StoragePtr storage;
        if (!inner_table_function_ast)
        {
            String database_name = loop_database_name;
            if (database_name.empty())
                database_name = context->getCurrentDatabase();

            auto database = DatabaseCatalog::instance().getDatabase(database_name);
            storage = database->tryGetTable(loop_table_name, context);
            if (!storage)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table '{}' not found in database '{}'", loop_table_name, database_name);
            context->checkAccess(AccessType::SELECT, database_name, loop_table_name);

            /// An `Alias` publishes its target's metadata to the caller before any row is read, so
            /// the target must be readable in full here; the per-column check happens later, once
            /// the loop's own `SELECT` runs.
            if (const auto * alias = storage->as<StorageAlias>();
                alias && !alias->isTargetTableGranted(context, AccessType::SELECT, {}))
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Not enough privileges to read the table that {} points to",
                    StorageID{database_name, loop_table_name}.getNameForLogs());

            /// `StorageLoop` takes its columns from this table's metadata.
            refreshExternalMetadata(storage, context);
        }
        else
        {
            auto inner_table_function = TableFunctionFactory::instance().get(inner_table_function_ast, context);
            storage = inner_table_function->execute(
                    inner_table_function_ast,
                    context,
                    table_name,
                    std::move(cached_columns),
                    /*use_global_context=*/false,
                    /*is_insert_query=*/is_insert_query);
        }
        auto res = std::make_shared<StorageLoop>(
                StorageID(getDatabaseName(), table_name),
                storage,
                inner_table_function_ast ? inner_table_function_ast->clone() : nullptr
        );
        res->startup();
        return res;
    }

    void registerTableFunctionLoop(TableFunctionFactory & factory)
    {
        factory.registerFunction<TableFunctionLoop>(
                {.description = R"DOCS_MD(
## Syntax {#syntax}

```sql
SELECT ... FROM loop(database, table);
SELECT ... FROM loop(database.table);
SELECT ... FROM loop(table);
SELECT ... FROM loop(other_table_function(...));
```

## Arguments {#arguments}

| Argument                    | Description                                                                                                          |
|-----------------------------|----------------------------------------------------------------------------------------------------------------------|
| `database`                  | database name.                                                                                                       |
| `table`                     | table name.                                                                                                          |
| `other_table_function(...)` | other table function. Example: `SELECT * FROM loop(numbers(10));` `other_table_function(...)` here is `numbers(10)`. |

## Returned values {#returned-values}

Infinite loop to return query results.

## Examples {#examples}

Selecting data from ClickHouse:

```sql
SELECT * FROM loop(test_database, test_table);
SELECT * FROM loop(test_database.test_table);
SELECT * FROM loop(test_table);
```

Or using other table functions:

```sql
SELECT * FROM loop(numbers(3)) LIMIT 7;
   ┌─number─┐
1. │      0 │
2. │      1 │
3. │      2 │
   └────────┘
   ┌─number─┐
4. │      0 │
5. │      1 │
6. │      2 │
   └────────┘
   ┌─number─┐
7. │      0 │
   └────────┘
``` 
```sql
SELECT * FROM loop(mysql('localhost:3306', 'test', 'test', 'user', 'password'));
...
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{.custom = [](FunctionSecretArgumentsFinder & finder)
        {
            /// loop(table_function(...)); in `loop(database, table)` the first argument is a database name.
            if (finder.function->arguments->size() == 1)
                finder.maskUnknownTableFunction(0);
        }});
    }

}
