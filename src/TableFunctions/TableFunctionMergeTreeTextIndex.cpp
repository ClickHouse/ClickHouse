#include <Storages/StorageMergeTreeTextIndex.h>
#include <TableFunctions/ITableFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Interpreters/ITokenizer.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/CurrentThread.h>
#include <Common/quoteString.h>
#include <Access/Common/AccessFlags.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

class TableFunctionMergeTreeTextIndex : public ITableFunction
{
public:
    static constexpr auto name = "mergeTreeTextIndex";
    std::string getName() const override { return name; }

    /// The returned storage holds its source table's storage object, so a persisted table would keep the source undroppable.
    /// A persisted definition would also resolve the source table under the global context or the engine credentials.
    bool canBeUsedToCreateTable() const override { return false; }
    bool dependsOnCurrentUserGrants() const override { return true; }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;
    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    struct ResolvedIndex
    {
        StoragePtr source_table;
        /// The name the source table was found by, with the UUID of the table that was found.
        StorageID source_table_id = StorageID::createEmpty();
        /// The source metadata the index was built from.
        StorageMetadataPtr source_metadata;
        MergeTreeIndexPtr index;
    };

    /// Resolves the index of the source table and checks that the user may read it.
    ResolvedIndex resolveIndex(ContextPtr context) const;

    /// The result structure for the given resolved index.
    static ColumnsDescription getColumns(const MergeTreeIndexPtr & index);

    const char * getStorageEngineName() const override
    {
        return "";
    }

    String source_database;
    String source_table;
    String source_index_name;
};

void TableFunctionMergeTreeTextIndex::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;
    if (args_func.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function ({}) must have arguments", quoteString(getName()));

    ASTs & args = args_func.at(0)->children;
    if (args.size() != 3)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Table function '{}' must have 3 arguments (database, table, index_name), got: {}", getName(), args.size());

    auto database_arg = evaluateConstantExpressionForDatabaseName(args[0], context);
    auto table_arg = evaluateConstantExpressionOrIdentifierAsLiteral(args[1], context);
    auto index_name_arg = evaluateConstantExpressionOrIdentifierAsLiteral(args[2], context);

    source_database = checkAndGetLiteralArgument<String>(database_arg, "database");
    source_table = checkAndGetLiteralArgument<String>(table_arg, "table");
    source_index_name = checkAndGetLiteralArgument<String>(index_name_arg, "index_name");
}

static boost::intrusive_ptr<DataTypeEnum8> getDictionaryCompressionType()
{
    DataTypeEnum8::Values values;
    values.emplace_back("raw", static_cast<Int8>(0));
    values.emplace_back("front_coded", static_cast<Int8>(1));
    return make_intrusive<DataTypeEnum8>(std::move(values));
}

TableFunctionMergeTreeTextIndex::ResolvedIndex TableFunctionMergeTreeTextIndex::resolveIndex(ContextPtr context) const
{
    /// A table persisted before that was forbidden resolves the function under the load context, which has no user.
    if (!context->getUserID())
    {
        context = CurrentThread::tryGetQueryContext();
        if (!context)
            throw Exception(ErrorCodes::ACCESS_DENIED, "Table function 'mergeTreeTextIndex' cannot check the access of the user outside of a query");
    }

    /// Otherwise the errors below would reveal the engine and the indexes of a table the user cannot see.
    context->checkAccess(AccessType::SHOW_TABLES, source_database, source_table);

    StorageID source_table_id{source_database, source_table};
    auto source_table_ptr = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(source_table_id, context));
    /// The metadata of an `Alias` is its target's, so the index below is the target's index.
    StorageAlias::checkTargetGrantedIfAlias(source_table_ptr, context, AccessType::SHOW_COLUMNS, source_table_id);
    StorageID found_source_table_id = source_table_id;
    /// NOLINT(storage-live-name): only the UUID, which a rename does not change
    found_source_table_id.uuid = source_table_ptr->getStorageID().uuid;
    const auto metadata_handle = source_table_ptr->getInMemoryMetadataPtr(context, false);
    StorageMetadataPtr metadata_snapshot = metadata_handle;
    const auto & index_desc = metadata_snapshot->getSecondaryIndices().getByName(source_index_name);

    if (index_desc.type != "text")
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Got index '{}' of type '{}', expected 'text'",
            source_index_name, index_desc.type);

    const auto * merge_tree = castStorage<MergeTreeData>(source_table_ptr, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Storage MergeTreeTextIndex expected MergeTree table, got: {}", source_table_ptr->getName());

    auto text_index = MergeTreeIndexFactory::instance().get(metadata_snapshot, index_desc, *merge_tree->getSettings());
    StorageMergeTreeTextIndex::checkAccess(context, *source_table_ptr, found_source_table_id, *metadata_snapshot, *text_index);
    return {std::move(source_table_ptr), std::move(found_source_table_id), std::move(metadata_snapshot), std::move(text_index)};
}

ColumnsDescription TableFunctionMergeTreeTextIndex::getColumns(const MergeTreeIndexPtr & index)
{
    NamesAndTypesList columns
    {
        {"part_name", make_intrusive<DataTypeString>()},
        {"token", make_intrusive<DataTypeString>()},
    };

    /// A `keyValuePairs` token is a `(key, value)` pair of a `Map` with a binary trailer. Expose its parts.
    const auto & text_index = typeid_cast<const MergeTreeIndexText &>(*index);

    if (text_index.tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
    {
        columns.emplace_back("token_key", make_intrusive<DataTypeString>());
        columns.emplace_back("token_value", make_intrusive<DataTypeString>());
    }

    columns.insert(columns.end(),
    {
        {"dictionary_compression", getDictionaryCompressionType()},
        {"cardinality", make_intrusive<DataTypeUInt64>()},
        {"num_posting_blocks", make_intrusive<DataTypeUInt64>()},
        {"has_embedded_postings", make_intrusive<DataTypeUInt8>()},
        {"has_raw_postings", make_intrusive<DataTypeUInt8>()},
        {"has_compressed_postings", make_intrusive<DataTypeUInt8>()},
    });

    return ColumnsDescription{columns};
}

ColumnsDescription TableFunctionMergeTreeTextIndex::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    /// Resolving is also where e.g. `remote` over a local shard checks the access of the user.
    return getColumns(resolveIndex(context).index);
}

StoragePtr TableFunctionMergeTreeTextIndex::executeImpl(
    const ASTPtr & /*ast_function*/,
    ContextPtr context,
    const std::string & table_name,
    ColumnsDescription /*cached_columns*/,
    bool /*is_insert_query*/) const
{
    /// The structure comes from the same index object the storage reads with, so the two cannot diverge.
    auto [source_table_ptr, source_table_id, source_metadata, text_index] = resolveIndex(context);
    auto columns = getColumns(text_index);
    StorageID storage_id(getDatabaseName(), table_name);

    auto res = std::make_shared<StorageMergeTreeTextIndex>(
        std::move(storage_id),
        std::move(source_table_ptr),
        std::move(source_table_id),
        std::move(source_metadata),
        std::move(text_index),
        std::move(columns));

    res->startup();
    return res;
}

void registerTableFunctionMergeTreeTextIndex(TableFunctionFactory & factory);
void registerTableFunctionMergeTreeTextIndex(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMergeTreeTextIndex>(
        {.description = R"DOCS_MD(
Represents the dictionary of a text index in MergeTree tables.
Returns tokens with their posting list metadata.
It can be used for introspection.

## Syntax {#syntax}

```sql
mergeTreeTextIndex(database, table, index_name)
```

## Arguments {#arguments}

| Argument     | Description                                |
|--------------|--------------------------------------------|
| `database`   | The database name to read text index from. |
| `table`      | The table name to read text index from.    |
| `index_name` | The text index to read from.               |

## Returned value {#returned-value}

A table object with tokens and their posting list metadata.

If the index uses the `keyValuePairs` tokenizer, each token is a `(key, value)` pair of a `Map` column, and the result has two additional columns `token_key` and `token_value` with the decoded parts of the token.

The posting lists of the tokens are returned in the following virtual columns. They are not returned by `SELECT *` and must be selected explicitly.

| Column      | Type            | Description                                                                                                   |
|-------------|-----------------|---------------------------------------------------------------------------------------------------------------|
| `row_id`    | `UInt32`        | The number of a row of the data part (see `_part_offset`) from the posting list of the token.                 |
| `positions` | `Array(UInt32)` | The positions of the token in the row. Exists only if the index has the argument `support_phrase_search = 1`. |

If any of these columns is selected, the result has a row for each row in the posting list of each token, like `ARRAY JOIN` of the posting list: the other columns of the token are repeated in each of them.

The posting lists are returned as they are stored in the index of the data part, so they include the rows deleted by lightweight `DELETE` (see `_row_exists`) until the part is merged.

## Usage Example {#usage-example}

```sql title="Query"
CREATE TABLE tab
(
    id UInt64,
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab SELECT number, concatWithSeparator(' ', 'apple', 'banana') FROM numbers(500);
INSERT INTO tab SELECT 500 + number, concatWithSeparator(' ', 'cherry', 'date') FROM numbers(500);

SELECT * FROM mergeTreeTextIndex(currentDatabase(), tab, idx_s);
```

```text title="Response"
   ┌─part_name─┬─token──┬─dictionary_compression─┬─cardinality─┬─num_posting_blocks─┬─has_embedded_postings─┬─has_raw_postings─┬─has_compressed_postings─┐
1. │ all_1_1_0 │ apple  │ front_coded            │         500 │                  1 │                     0 │                0 │                       0 │
2. │ all_1_1_0 │ banana │ front_coded            │         500 │                  1 │                     0 │                0 │                       0 │
3. │ all_2_2_0 │ cherry │ front_coded            │         500 │                  1 │                     0 │                0 │                       0 │
4. │ all_2_2_0 │ date   │ front_coded            │         500 │                  1 │                     0 │                0 │                       0 │
   └───────────┴────────┴────────────────────────┴─────────────┴────────────────────┴───────────────────────┴──────────────────┴─────────────────────────┘
```

## Usage Example: Posting Lists {#usage-example-posting-lists}

```sql title="Query"
CREATE TABLE tab
(
    id UInt64,
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab VALUES (0, 'apple banana apple'), (1, 'banana cherry'), (2, 'cherry apple');

SELECT token, row_id, positions FROM mergeTreeTextIndex(currentDatabase(), tab, idx_s) ORDER BY token, row_id;
```

```text title="Response"
   ┌─token──┬─row_id─┬─positions─┐
1. │ apple  │      0 │ [0,2]     │
2. │ apple  │      2 │ [1]       │
3. │ banana │      0 │ [1]       │
4. │ banana │      1 │ [0]       │
5. │ cherry │      1 │ [1]       │
6. │ cherry │      2 │ [0]       │
   └────────┴────────┴───────────┘
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{},
        {.allow_readonly = true}
    );
}

}
