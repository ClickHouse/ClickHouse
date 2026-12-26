#include "config.h"

#if USE_YTSAURUS

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/StorageFactory.h>
#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Common/ErrorCodes.h>
#include <Core/Settings.h>
#include <Processors/Sources/YTsaurusSource.h>
#include <Core/YTsaurus/YTsaurusClient.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <QueryPipeline/Pipe.h>

#include <boost/algorithm/string/split.hpp>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNKNOWN_STORAGE;
}

namespace Setting
{
    extern const SettingsBool enable_ytsaurus_table_engine;
}

namespace YTsaurusSetting
{
    extern const YTsaurusSettingsBool encode_utf8;
    extern const YTsaurusSettingsBool enable_heavy_proxy_redirection;
    extern const YTsaurusSettingsUInt64Auto input_row_limit;
    extern const YTsaurusSettingsUInt64Auto output_row_limit;
    extern const YTsaurusSettingsUInt64 select_page_size;
}


void YTsaurusStorageConfiguration::validate() const
{
    if (cypress_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty `cypress_path` is passed to the YTsaurus data source");
    if (!std::in_range<Int64>(settings[YTsaurusSetting::select_page_size].value))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "YTsaurus setting `select_page_size` must fit in Int64");
    if (!std::in_range<Int64>(settings[YTsaurusSetting::input_row_limit].valueOr(0)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "YTsaurus setting `input_row_limit` must fit in Int64");
    if (!std::in_range<Int64>(settings[YTsaurusSetting::output_row_limit].valueOr(0)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "YTsaurus setting `output_row_limit` must fit in Int64");
}

StorageYTsaurus::StorageYTsaurus(
    const StorageID & table_id_,
    YTsaurusStorageConfiguration configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment)
    : StorageWithCommonVirtualColumns{table_id_}
    , cypress_path(std::move(configuration_.cypress_path))
    , settings(configuration_.settings)
    , client_connection_info{
        .http_proxy_urls = std::move(configuration_.http_proxy_urls),
        .oauth_token = std::move(configuration_.oauth_token),
        .encode_utf8 = settings[YTsaurusSetting::encode_utf8],
        .enable_heavy_proxy_redirection = settings[YTsaurusSetting::enable_heavy_proxy_redirection],
    }
    , log(getLogger("StorageYTsaurus(" + table_id_.table_name + ")"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageYTsaurus::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

Pipe StorageYTsaurus::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    BlockPtr sample_block = std::make_shared<Block>();
    ColumnsDescription columns_description = storage_snapshot->metadata->getColumns();
    for (const String & column_name : column_names)
    {
        auto column_data = columns_description.getPhysical(column_name);
        sample_block->insert({ column_data.type, column_data.name });
    }

    YTsaurusClientPtr client(new YTsaurusClient(context, client_connection_info));
    return YTsaurusSourceFactory::createPipe(client, cypress_path, {.settings = settings}, sample_block, max_block_size, num_streams);
}

YTsaurusStorageConfiguration StorageYTsaurus::processNamedCollectionResult(
    const NamedCollection & named_collection, const YTsaurusSettings& settings, bool is_for_dictionary = false)
{
    ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> required_arguments = {"http_proxy_urls", "cypress_path", "oauth_token"};
    ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> optional_arguments = {"ytsaurus_columns_description"};
    if (is_for_dictionary)
    {
        for (const auto & name : settings.getAllRegisteredNames())
        {
            optional_arguments.insert(name);
        }
        optional_arguments.insert("name");
    }
    validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(named_collection, required_arguments, optional_arguments);


    YTsaurusStorageConfiguration configuration{.settings = settings};
    configuration.settings.loadFromNamedCollection(named_collection);

    boost::split(configuration.http_proxy_urls, named_collection.get<String>("http_proxy_urls"), [](char c) { return c == '|'; });
    configuration.cypress_path = named_collection.get<String>("cypress_path");
    configuration.oauth_token = named_collection.get<String>("oauth_token");

    if (is_for_dictionary)
    {
        auto column_description = named_collection.getOrDefault<String>("ytsaurus_columns_description", "");
        if (!column_description.empty())
            configuration.ytsaurus_columns_description = std::move(column_description);
    }
    configuration.validate();
    return configuration;
}

SecretArgumentsSpec ytsaurusSecretArguments()
{
    /// YTsaurus('http_proxy_url', 'cypress_path', 'oauth_token')
    return {.positional_secret_slots = {2}, .secret_keys = {"oauth_token"}, .destination_keys = {"http_proxy_urls"}};
}

YTsaurusStorageConfiguration StorageYTsaurus::getConfiguration(ASTs engine_args, const YTsaurusSettings & settings, ContextPtr context, const StorageID * table_id)
{
    if (auto named_collection = tryGetNamedCollectionWithOverrides(engine_args, context, ytsaurusSecretArguments(), true, nullptr, table_id))
    {
        return StorageYTsaurus::processNamedCollectionResult(*named_collection, settings);
    }
    YTsaurusStorageConfiguration configuration{.settings = settings};
    if (engine_args.size() == 3)
    {
        for (auto & engine_arg : engine_args)
        {
            engine_arg = evaluateConstantExpressionOrIdentifierAsLiteral(engine_arg, context);
        }
        boost::split(configuration.http_proxy_urls, checkAndGetLiteralArgument<String>(engine_args[0], "http_proxy_urls"), [](char c) { return c == '|'; });
        configuration.cypress_path = checkAndGetLiteralArgument<String>(engine_args[1], "cypress_path");
        configuration.oauth_token = checkAndGetLiteralArgument<String>(engine_args[2], "oauth_token");
    }
    else
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Incorrect Ytsarurus table schema. Expected YTsaurus(http_proxy_url, cypress_path, oauth_token)");
    configuration.validate();
    return configuration;
}

void registerStorageYTsaurus(StorageFactory & factory);
void registerStorageYTsaurus(StorageFactory & factory)
{
    factory.registerStorage("YTsaurus", [](const StorageFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_ytsaurus_table_engine])
            throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Table engine YTsaurus is experimental. "
                "Set `enable_ytsaurus_table_engine` setting to enable it");
        YTsaurusSettings settings;
        settings.loadFromQuery(*args.storage_def);
        auto configuration = StorageYTsaurus::getConfiguration(args.engine_args, settings, args.getLocalContext(), &args.table_id);
        /// Skipped for a stored definition so that a forbidden header does not block server startup;
        /// the client still checks it.
        if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()))
            YTsaurusClient::checkHeaders(args.getLocalContext(), configuration.oauth_token);
        return std::make_shared<StorageYTsaurus>(
            args.table_id,
            std::move(configuration),
            args.columns,
            args.constraints,
            args.comment);
    },
    ytsaurusSecretArguments(),
    {
        .supports_settings = true,
        .source_access_type = AccessTypeObjects::Source::YTSAURUS,
        .named_collection_argument = true,
        .has_builtin_setting_fn = YTsaurusSettings::hasBuiltin,
        /// The settings only the YTsaurus dictionary sources take are rejected by the table engine.
        .enumerate_engine_settings_fn = enumerateCompiledDefaultsExcept<YTsaurusSettings, YTsaurusSettings::isDictionaryOnlySetting>,
    },
    Documentation{
        .description = R"DOCS_MD(
# YTsaurus table engine

<ExperimentalBadge/>
<CloudNotSupportedBadge/>

The YTsaurus table engine allows you to import data from a YTsaurus cluster.

## Creating a table {#creating-a-table}

```sql
    CREATE TABLE [IF NOT EXISTS] [db.]table_name
    (
        name1 [type1],
        name2 [type2], ...
    ) ENGINE = YTsaurus('http_proxy_url', 'cypress_path', 'oauth_token')
```

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable usage of the YTsaurus table engine
using setting [`enable_ytsaurus_table_engine`](/reference/settings/session-settings/enable#enable_ytsaurus_table_engine).

You can do so using:

`SET enable_ytsaurus_table_engine = 1`.
</Info>

**Engine parameters**

- `http_proxy_url` — URL to the YTsaurus http proxy.
- `cypress_path` — Cypress path to the data source.
- `oauth_token` — OAuth token.

## Usage example {#usage-example}

Shows a query creating the YTsaurus table:

```sql title="Query"
SHOW CREATE TABLE yt_saurus;
```

```sql title="Response"
CREATE TABLE yt_saurus
(
    `a` UInt32,
    `b` String
)
ENGINE = YTsaurus('http://localhost:8000', '//tmp/table', 'password')
```

To return the data from the table, run:

```sql title="Query"
SELECT * FROM yt_saurus;
```

```response title="Response"
┌──a─┬─b──┐
│ 10 │ 20 │
└────┴────┘
```

## Data types {#data-types}

### Primitive data types {#primitive-data-types}

| YTsaurus data type | ClickHouse data type    |
| ------------------ | ----------------------- |
| `int8`             | `Int8`                  |
| `int16`            | `Int16`                 |
| `int32`            | `Int32`                 |
| `int64`            | `Int64`                 |
| `uint8`            | `UInt8`                 |
| `uint16`           | `UInt16`                |
| `uint32`           | `UInt32`                |
| `uint64`           | `UInt64`                |
| `float`            | `Float32`               |
| `double`           | `Float64`               |
| `boolean`          | `Bool`                  |
| `string`           | `String`                |
| `utf8`             | `String`                |
| `json`             | `JSON`                  |
| `yson(type_v3)`    | `JSON`                  |
| `uuid`             | `UUID`                  |
| `date32`           | `Date`(Not supported yet)|
| `datetime64`       | `Int64`                 |
| `timestamp64`      | `Int64`                 |
| `interval64`       | `Int64`                 |
| `date`             | `Date`(Not supported yet)|
| `datetime`         | `DateTime`              |
| `timestamp`        | `DateTime64(6)`         |
| `interval`         | `UInt64`                |
| `any`              | `String`                |
| `null`             | `Nothing`               |
| `void`             | `Nothing`               |
| `T` with `required = False`| `Nullable(T)`   |

### Composite types {#composite-data-types}

| YTsaurus data type | ClickHouse data type |
| ------------------ | -------------------- |
| `decimal`          | `Decimal`            |
| `optional`         | `Nullable`           |
| `list`             | `Array`              |
| `struct`           | `NamedTuple`         |
| `tuple`            | `Tuple`              |
| `variant`          | `Variant`            |
| `dict`             | `Array(Tuple(...))   |
| `tagged`           | `T`                  |

**See Also**

- [ytsaurus](/reference/functions/table-functions/ytsaurus) table function
- [ytsaurus data schema](https://ytsaurus.tech/docs/en/user-guide/storage/static-schema)
- [ytsaurus data types](https://ytsaurus.tech/docs/en/user-guide/storage/data-types)
)DOCS_MD",
        .syntax = "ENGINE = YTsaurus('http_proxy_url', 'cypress_path', 'oauth_token')",
    });
}

}
#endif
