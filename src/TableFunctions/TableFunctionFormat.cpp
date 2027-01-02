#include <Formats/ReadSchemaUtils.h>

#include <Core/Block_fwd.h>
#include <Core/Settings.h>

#include <IO/ReadBufferFromString.h>

#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <Parsers/ASTLiteral.h>

#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Storages/StorageValues.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <TableFunctions/TableFunctionFactory.h>


namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsBool use_concurrency_control;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/* format(format_name, structure, data) - parses data according to the specified format and structure.
 * format(format_name, data) - infers the schema from the data and parses it according to the specified format.
 * format(data) - detects the format, infers the schema and parses data according to inferred format and structure.
 */
class TableFunctionFormat : public ITableFunction
{
public:
    static constexpr auto name = "format";
    std::string getName() const override { return name; }
    bool hasStaticStructure() const override { return false; }
    /// An explicit structure is known without parsing the data. The structure is not static, so that a table `AS` the function
    /// parses the data when it is first read, not when it is loaded, which would fail the loading for data that does not parse.
    bool hasStructureKnownWithoutReading() const override { return structure != "auto"; }
    /// Its storage, `StorageValues`, has no virtual columns, so no column outside the structure, which is told without parsing
    /// the data.
    std::optional<bool> mayHaveColumnOutsideStructure(const String &, const ContextPtr &) const override { return false; }
    std::optional<bool> storageSupportsSubcolumns() const override { return true; }

private:
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;
    const char * getStorageEngineName() const override
    {
        /// No underlying storage engine
        return "";
    }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    Block parseData(const ColumnsDescription & columns, const String & format_name, const ContextPtr & context) const;

    String format = "auto";
    String structure = "auto";
    String data;
};

void TableFunctionFormat::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;

    if (args_func.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments", getName());

    ASTs & args = args_func.at(0)->children;

    if (args.empty() || args.size() > 3)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function '{}' requires from 1 to 3 arguments: [format, [structure]], data", getName());

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    data = checkAndGetLiteralArgument<String>(args.back(), "data");
    if (args.size() > 1)
        format = checkAndGetLiteralArgument<String>(args[0], "format");
    if (args.size() == 3)
        structure = checkAndGetLiteralArgument<String>(args[1], "structure");
}

ColumnsDescription TableFunctionFormat::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    if (structure == "auto")
    {
        SingleReadBufferIterator read_buffer_iterator(std::make_unique<ReadBufferFromString>(data));
        if (format == "auto")
            return detectFormatAndReadSchema(std::nullopt, read_buffer_iterator, context).first;
        return readSchemaFromFormat(format, std::nullopt, read_buffer_iterator, context);
    }
    return parseColumnsListFromString(structure, context);
}

Block TableFunctionFormat::parseData(const ColumnsDescription & columns, const String & format_name, const ContextPtr & context) const
{
    Block block;
    for (const auto & name_and_type : columns.getAllPhysical())
        block.insert({name_and_type.type->createColumn(), name_and_type.type, name_and_type.name});

    auto read_buf = std::make_unique<ReadBufferFromString>(data);
    auto input_format = context->getInputFormat(format_name, *read_buf, block, context->getSettingsRef()[Setting::max_block_size]);
    QueryPipelineBuilder builder;
    builder.init(Pipe(input_format));
    if (columns.hasDefaults())
    {
        builder.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<AddingDefaultsTransform>(header, columns, *input_format, context);
        });
    }

    builder.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);
    auto pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
    auto reader = std::make_unique<PullingPipelineExecutor>(*pipeline);

    Blocks blocks;
    while (reader->pull(block))
        blocks.push_back(std::move(block));

    /// In case when data contains more then 1 block we combine
    /// them all to one big block (this is considered a rare case).
    Block res = concatenateBlocks(blocks);

    /// When no rows are produced the result carries no columns, which would make
    /// `StorageValues` unable to resolve them. Preserve the inferred structure.
    if (res.columns() == 0)
        res = reader->getHeader().cloneEmpty();

    return res;
}

StoragePtr TableFunctionFormat::executeImpl(const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription /*cached_columns*/, bool /*is_insert_query*/) const
{
    ColumnsDescription columns;
    String format_name = format;
    if (structure == "auto")
    {
        SingleReadBufferIterator read_buffer_iterator(std::make_unique<ReadBufferFromString>(data));
        if (format_name == "auto")
            std::tie(columns, format_name) = detectFormatAndReadSchema(std::nullopt, read_buffer_iterator, context);
        else
            columns = readSchemaFromFormat(format, std::nullopt, read_buffer_iterator, context);
    }
    else
    {
        columns = parseColumnsListFromString(structure, context);
    }

    Block res_block = parseData(columns, format_name, context);
    auto res = std::make_shared<StorageValues>(StorageID(getDatabaseName(), table_name), columns, res_block);
    res->startup();
    return res;
}

const FunctionDocumentation format_table_function_documentation =
{
    .description=R"DOCS_MD(
Parses data from arguments according to the specified input format. If the `structure` argument is not specified, it is extracted from the data. When only `data` is provided, the format is detected automatically and the structure is extracted from the data.

## Syntax {#syntax}

```sql
format(format_name, [structure], data)
format(data)
```

## Arguments {#arguments}

- `format_name` — The [format](/reference/formats/index) of the data. Omit to detect the format automatically.
- `structure` — The structure of the table. Optional. Format: `column1_name column1_type, column2_name column2_type, ...`.
- `data` — A string literal or constant expression that returns data in the specified or automatically detected format.

## Returned value {#returned-value}

A table with data parsed from `data` according to the specified or automatically detected format and the specified or extracted structure.

## Examples {#examples}

With automatic format detection:

```sql title="Query"
SELECT * FROM format('{"a": 1}')
```

```response title="Response"
┌─a─┐
│ 1 │
└───┘
```

Without `structure` argument:

```sql title="Query"
SELECT * FROM format(JSONEachRow,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌───b─┬─a─────┐
│ 111 │ Hello │
│ 123 │ World │
│ 112 │ Hello │
│ 124 │ World │
└─────┴───────┘
```

```sql title="Query"
DESC format(JSONEachRow,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ b    │ Nullable(Float64) │              │                    │         │                  │                │
│ a    │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

With `structure` argument:

```sql title="Query"
SELECT * FROM format(JSONEachRow, 'a String, b UInt32',
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$)
```

```response title="Response"
┌─a─────┬───b─┐
│ Hello │ 111 │
│ World │ 123 │
│ Hello │ 112 │
│ World │ 124 │
└───────┴─────┘
```

## Related {#related}

- [Formats](/reference/formats/index)
)DOCS_MD",
    .examples
    {
        {
            "First example",
            R"(SELECT * FROM format(JSONEachRow,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$))",
            R"(┌───b─┬─a─────┐
│ 111 │ Hello │
│ 123 │ World │
│ 112 │ Hello │
│ 124 │ World │
└─────┴───────┘)"
        },
        {
            "Second example",
            R"(DESCRIBE format(JSONEachRow,
$$
{"a": "Hello", "b": 111}
{"a": "World", "b": 123}
{"a": "Hello", "b": 112}
{"a": "World", "b": 124}
$$))",
            R"(┌─name─┬─type──────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ b    │ Nullable(Float64) │              │                    │         │                  │                │
│ a    │ Nullable(String)  │              │                    │         │                  │                │
└──────┴───────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘)"
        },
    },
    .category = FunctionDocumentation::Category::TableFunction
};

}


void registerTableFunctionFormat(TableFunctionFactory & factory);
void registerTableFunctionFormat(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionFormat>(format_table_function_documentation, SecretArgumentsSpec{}, {false}, TableFunctionFactory::Case::Insensitive);
}

}
