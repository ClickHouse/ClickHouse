#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Elasticsearch/ElasticsearchConfiguration.h>
#include <Storages/Elasticsearch/ElasticsearchSettings.h>
#include <Storages/Elasticsearch/StorageElasticsearch.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_elasticsearch;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{
class TableFunctionElasticsearch : public ITableFunction
{
public:
    static constexpr auto name = "elasticsearch";

    std::string getName() const override { return name; }

    bool hasStaticStructure() const override { return true; }

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "Elasticsearch"; }

    String getFunctionURI() const override { return configuration->url; }

    String getUsedNamedCollectionName() const override { return configuration ? configuration->named_collection_name : String{}; }

    ColumnsDescription getActualTableStructure(ContextPtr /*context*/, bool is_insert_query) const override;

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    std::shared_ptr<ElasticsearchConfiguration> configuration;
    ElasticsearchSettings settings_provided_in_call;
    ColumnsDescription structure_columns;
};

StoragePtr TableFunctionElasticsearch::executeImpl(
    const ASTPtr & /*ast_function*/,
    ContextPtr context,
    const String & table_name,
    ColumnsDescription cached_columns,
    bool is_insert_query) const
{
    auto columns = cached_columns.empty() ? getActualTableStructure(context, is_insert_query) : std::move(cached_columns);
    StorageElasticsearch::checkColumns(columns);
    auto es_settings_ptr = std::make_unique<ElasticsearchSettings>(settings_provided_in_call);
    auto storage = std::make_shared<StorageElasticsearch>(
        StorageID(getDatabaseName(), table_name), *configuration, columns, ConstraintsDescription(), String{}, std::move(es_settings_ptr));
    storage->startup();
    return storage;
}

ColumnsDescription TableFunctionElasticsearch::getActualTableStructure(ContextPtr /*context*/, bool /*is_insert_query*/) const
{
    if (!structure_columns.empty())
        return structure_columns;
    return StorageElasticsearch::getDefaultColumns();
}

VectorWithMemoryTracking<size_t> TableFunctionElasticsearch::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    const auto & arguments = query_node_table_function->as<TableFunctionNode &>().getArguments().getNodes();

    VectorWithMemoryTracking<size_t> result;
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto * function_node = arguments[i]->as<FunctionNode>();
        if (function_node && function_node->getFunctionName() == "query")
            result.push_back(i);
    }
    return result;
}

void TableFunctionElasticsearch::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    if (context->hasQueryContext() && !context->getSettingsRef()[Setting::enable_elasticsearch])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The elasticsearch table function is disabled. Set `enable_elasticsearch` setting to enable it");

    const auto & func_args = ast_function->as<ASTFunction &>();
    if (!func_args.arguments)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function '{}' must have arguments", getName());

    ASTs args = func_args.arguments->children;

    for (auto it = args.begin(); it != args.end(); ++it)
    {
        const ASTSetQuery * settings_ast = (*it)->as<ASTSetQuery>();
        if (settings_ast)
        {
            settings_provided_in_call.loadFromQuery(*settings_ast);
            settings_provided_in_call.sanityCheck();
            args.erase(it);
            break;
        }
    }

    for (auto it = args.begin(); it != args.end(); ++it)
    {
        const ASTFunction * func_ast = (*it)->as<ASTFunction>();
        if (!func_ast || func_ast->name != "equals" || !func_ast->arguments || func_ast->arguments->children.size() != 2)
            continue;

        if (tryGetIdentifierName(func_ast->arguments->children[0]) != "structure")
            continue;

        auto structure = checkAndGetLiteralArgument<String>(func_ast->arguments->children[1], "structure");
        structure_columns = parseColumnsListFromString(structure, context);
        StorageElasticsearch::checkColumns(structure_columns);
        args.erase(it);
        break;
    }

    const ASTs unevaluated_args = args;
    configuration = std::make_shared<ElasticsearchConfiguration>(ElasticsearchConfiguration::fromArguments(args, context));

    auto & persisted_args = func_args.arguments->children;
    for (size_t i = 0; i < args.size(); ++i)
        std::ranges::replace(persisted_args, unevaluated_args[i], args[i]);
}

}

void registerTableFunctionElasticsearch(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionElasticsearch>(
        {
            .description = R"DOCS_MD(
<BetaBadge/>

Allows `SELECT` queries on documents of an index in [Elasticsearch](https://www.elastic.co/elasticsearch). Each document is returned as one row: its `_source` is exposed as a single column of the [JSON](/reference/data-types/newjson) type, and the document id and index name are available as virtual columns. The function is read-only.

## Syntax {#syntax}

```sql
elasticsearch('url', 'index'[, 'user', 'password'][, query('...')][, key = value, ...][, structure = 'document JSON'][, SETTINGS ...])
elasticsearch(named_collection[, query('...')][, key = value, ...][, structure = 'document JSON'][, SETTINGS ...])
```

<Note>
The Elasticsearch integration is in beta. Enable it with the [`enable_elasticsearch`](/reference/settings/session-settings/enable#enable_elasticsearch) setting:

```sql
SET enable_elasticsearch = 1;
```
</Note>

## Arguments {#arguments}

The function has the same arguments as the [`Elasticsearch` table engine](/reference/engines/table-engines/integrations/elasticsearch#creating-a-table), and also:

- `structure` — The table structure in the form `'name JSON'`. The structure must contain exactly one column of type `JSON`; the names `_id` and `_index` are reserved. Default: `'document JSON'`.

The read settings `keep_alive` and `page_size` can be passed in a trailing `SETTINGS` clause.

See the page of the table engine also for the authentication methods, virtual columns, filter pushdown, parallel reading and limitations.

## Examples {#examples}

Count the documents of an index:

```sql
SELECT count(_id)
FROM elasticsearch('https://localhost:9200', 'logs', 'elastic', 'changeme');
```

Read fields of the documents as subcolumns of the `JSON` column:

```sql
SELECT _id, document.timestamp, document.message
FROM elasticsearch('https://localhost:9200', 'logs', api_key = '...')
ORDER BY document.timestamp DESC
LIMIT 10;
```

Filter on the Elasticsearch side with a Query DSL object and tune the page size:

```sql
SELECT _id
FROM elasticsearch('https://localhost:9200', 'logs',
                   query('{"term": {"level": "error"}}'),
                   bearer_token = '...',
                   SETTINGS page_size = 1000);
```

## Related {#related}

- [`Elasticsearch` table engine](/reference/engines/table-engines/integrations/elasticsearch)
)DOCS_MD",
            .category = FunctionDocumentation::Category::TableFunction
        },
        elasticsearchSecretArguments(),
        {.named_collection_argument = 0});
}

}
