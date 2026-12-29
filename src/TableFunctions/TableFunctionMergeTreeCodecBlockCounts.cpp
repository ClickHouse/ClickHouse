#include <Storages/StorageMergeTreeCodecBlockCounts.h>

#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/quoteString.h>

namespace DB
{

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int LOGICAL_ERROR;
}

class TableFunctionMergeTreeCodecBlockCounts : public ITableFunction
{
public:
    static constexpr auto name = "mergeTreeCodecBlockCounts";
    std::string getName() const override { return name; }

    /// Refused in line with the other `MergeTree` introspection table functions. This storage holds only the source
    /// table's name and resolves it on every read, so it pins nothing, but the persisted form has no uses and is
    /// refused for all of them alike, so that none of them has to stay correct while outliving its query.
    bool canBeUsedToCreateTable() const override { return false; }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;
    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    std::optional<QualifiedArguments> getQualifiedArguments(const ContextPtr &) const override
    {
        return QualifiedArguments{2, {source_table_id.database_name, source_table_id.table_name}};
    }

private:
    /// The fixed structure. It is not derived from the source table, but the table function does not declare it as
    /// static: resolving it is a read of the source table and has to check access to it, see `getActualTableStructure`.
    static ColumnsDescription getColumns();

    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return ""; }

    StorageID source_table_id{StorageID::createEmpty()};
};

void TableFunctionMergeTreeCodecBlockCounts::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;
    if (args_func.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function ({}) must have arguments.", quoteString(getName()));

    ASTs & args = args_func.at(0)->children;
    if (args.size() != 2)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Table function '{}' must have 2 arguments (database, table), got: {}",
            getName(),
            args.size());

    args[0] = evaluateConstantExpressionForDatabaseName(args[0], context);
    args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(args[1], context);

    auto database = checkAndGetLiteralArgument<String>(args[0], "database");
    auto table = checkAndGetLiteralArgument<String>(args[1], "table");

    source_table_id = StorageID{database, table};
}

ColumnsDescription TableFunctionMergeTreeCodecBlockCounts::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    /// The structure is fixed, so nothing in it depends on the source table. The table is still resolved here, because
    /// resolving the structure is a read of it and needs the same access as reading it: this is what `DESCRIBE`
    /// goes through, under the context of the user who asks.
    StorageMergeTreeCodecBlockCounts::resolveSourceTable(source_table_id, context);
    return getColumns();
}

ColumnsDescription TableFunctionMergeTreeCodecBlockCounts::getColumns()
{
    auto codec_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeUInt64>());

    ColumnsDescription columns;
    columns.add({"part_name", make_intrusive<DataTypeString>(), "Active data part the column belongs to."});
    columns.add({"column", make_intrusive<DataTypeString>(), "Column name."});
    columns.add(
        {"substream",
         make_intrusive<DataTypeString>(),
         "Physical stream of the column the counts are for. Matches `system.parts_columns.substreams`."});
    auto nullable_uint64 = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>());
    columns.add(
        {"data_compressed_bytes", nullable_uint64, "Size of compressed data in the substream, in bytes. NULL for `Compact` parts."});
    columns.add(
        {"data_uncompressed_bytes", nullable_uint64, "Size of uncompressed data in the substream, in bytes. NULL for `Compact` parts."});
    columns.add(
        {"codec_block_counts",
         codec_map,
         "The number of compressed blocks of this substream grouped by codec. Empty for `Compact` parts."});
    return columns;
}

StoragePtr TableFunctionMergeTreeCodecBlockCounts::executeImpl(
    const ASTPtr & /*ast_function*/,
    ContextPtr /*context*/,
    const std::string & table_name,
    ColumnsDescription /*cached_columns*/,
    bool /*is_insert_query*/) const
{
    /// Deliberately does not resolve the source table. Building the storage discloses nothing, because its structure
    /// is fixed, and the storage may be built and read under different contexts (`EXPLAIN` builds it without reading).
    /// The source is resolved and checked by `StorageMergeTreeCodecBlockCounts::read`, on the path that reads its data,
    /// under the context of the user who reads.
    StorageID storage_id(getDatabaseName(), table_name);
    auto res = std::make_shared<StorageMergeTreeCodecBlockCounts>(std::move(storage_id), source_table_id, getColumns());

    res->startup();
    return res;
}

void registerTableFunctionMergeTreeCodecBlockCounts(TableFunctionFactory & factory);
void registerTableFunctionMergeTreeCodecBlockCounts(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMergeTreeCodecBlockCounts>(
        {.description = R"DOCS_MD(
Reports, per (part, column, substream) of a MergeTree table, how many compressed blocks use each codec. This is how you observe adaptive codec selection (enabled by `enable_adaptive_codec_selection` setting), which can pick a codec per block for default-codec columns.

Selecting `codec_block_counts` reads `.bin` data files, not just metadata. The other columns are metadata-only.

Parts that do not record their substreams in `columns_substreams.txt` are not listed.

Every reported value is derived from the table's data, so reading any column of the result requires the `SELECT` privilege on all columns of the table. A grant that covers only some of the columns is not enough. The privilege is also required to resolve the structure of the function, e.g. by `DESCRIBE`. A user who is not allowed to see the table at all, that is, one without the `SHOW TABLES` privilege on it, gets `ACCESS_DENIED` whether or not it exists, so the function does not tell such a user which tables exist.

If a row policy applies to the table for the current user, reading the function throws `ACCESS_DENIED`. Every column describes whole parts, including the rows the policy hides. For example, the part name contains the partition ID.

## Syntax {#syntax}

```sql
mergeTreeCodecBlockCounts(database, table)
```

## Arguments {#arguments}

| Argument   | Description                          |
|------------|--------------------------------------|
| `database` | The database name of the table.      |
| `table`    | The MergeTree table name.            |

## Returned value {#returned-value}

A table object with one row per (active part, column, substream) of the source table:

- `part_name` ([String](/reference/data-types/string)) — The active data part the column belongs to.
- `column` ([String](/reference/data-types/string)) — The column name.
- `substream` ([String](/reference/data-types/string)) — The physical stream of the column the counts are for. Matches `system.parts_columns.substreams`.
- `data_compressed_bytes` ([Nullable(UInt64)](/reference/data-types/nullable)) — Size of compressed data in the substream, in bytes. `NULL` for `Compact` parts.
- `data_uncompressed_bytes` ([Nullable(UInt64)](/reference/data-types/nullable)) — Size of uncompressed data in the substream, in bytes. `NULL` for `Compact` parts.
- `codec_block_counts` ([Map(String, UInt64)](/reference/data-types/map)) — The number of compressed blocks of this substream grouped by codec. A key lists the codec families of the block's chain, e.g. `Delta, ZSTD`, without arguments such as levels and widths, and `LZ4HC` appears as `LZ4`. Empty for `Compact` parts, whose columns share one data file and so have no per-stream codec attribution.

## Usage example {#usage-example}

```sql
CREATE TABLE mt (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO mt SELECT number FROM numbers(100000);

SELECT column, substream, codec_block_counts
FROM mergeTreeCodecBlockCounts(currentDatabase(), mt);
```

```text
┌─column─┬─substream─┬─codec_block_counts─┐
│ a      │ a         │ {'LZ4':13}         │
└────────┴───────────┴────────────────────┘
```

Column-level totals are a `GROUP BY column` with [`sumMap`](/reference/functions/aggregate-functions/sumMap):

```sql
SELECT column, sumMap(codec_block_counts)
FROM mergeTreeCodecBlockCounts(currentDatabase(), mt)
GROUP BY column;
```

A `LowCardinality` column reports its dictionary and indexes streams separately:

```sql
CREATE TABLE mt_lc (s LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO mt_lc SELECT toString(number % 1000) FROM numbers(1000000);

SELECT substream, codec_block_counts
FROM mergeTreeCodecBlockCounts(currentDatabase(), mt_lc)
WHERE column = 's'
ORDER BY substream;
```

```text
┌─substream─┬─codec_block_counts─┐
│ s         │ {'LZ4':31}         │
│ s.dict    │ {'LZ4':1}          │
└───────────┴────────────────────┘
```
)DOCS_MD",
         .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{},
        {.allow_readonly = true});
}

}
