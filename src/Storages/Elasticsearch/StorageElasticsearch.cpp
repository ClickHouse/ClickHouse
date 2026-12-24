#include <algorithm>
#include <memory>
#include <optional>
#include <Columns/ColumnObject.h>
#include <Columns/IColumn.h>
#include <Columns/IColumn_fwd.h>
#include <Core/Block_fwd.h>
#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>

#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>

#include <Interpreters/Context.h>
#include <Columns/ColumnString.h>

#include <Processors/IProcessor_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Elasticsearch/ElasticsearchConfiguration.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Storages/Elasticsearch/ElasticsearchSettings.h>
#include <Storages/Elasticsearch/ElasticsearchSubcolumnPath.h>
#include <Storages/Elasticsearch/StorageElasticsearch.h>
#include <Storages/Elasticsearch/ElasticsearchClient.h>
#include <Storages/Elasticsearch/ElasticsearchFilterTranslator.h>

#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Transforms/ExtractColumnsTransform.h>

#include <Storages/IStorage.h>
#include <Core/Block.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/Operators.h>

#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/Documentation.h>
#include <Common/JSONBuilder.h>

#include <Storages/StorageFactory.h>

#include <fmt/ranges.h>
#include <Poco/JSON/Object.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool elasticsearch_filter_pushdown;
    extern const SettingsBool enable_elasticsearch;
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool parallelize_output_from_storages;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

ElasticsearchSourceFilter buildSourceFilter(const NamesAndTypesList & requested_columns, bool escape_dots_in_keys)
{
    ElasticsearchSourceFilter filter{.kind = ElasticsearchSourceFilter::Kind::None, .includes={}};

    for (const auto & column : requested_columns)
    {
        if (!isObject(column.getTypeInStorage()))
            continue;

        auto path = tryGetElasticsearchSourcePath(column, escape_dots_in_keys);
        if (!path)
            return {.kind = ElasticsearchSourceFilter::Kind::All, .includes={}};

        filter.kind = ElasticsearchSourceFilter::Kind::Includes;
        if (!std::ranges::contains(filter.includes, *path))
            filter.includes.push_back(std::move(*path));
    }

    return filter;
}

String formatSourceFilter(const ElasticsearchSourceFilter & filter)
{
    switch (filter.kind)
    {
        case ElasticsearchSourceFilter::Kind::None:
            return "false";
        case ElasticsearchSourceFilter::Kind::All:
            return "true";
        case ElasticsearchSourceFilter::Kind::Includes:
            return fmt::format("{}", fmt::join(filter.includes, ", "));
    }
}

}

class ElasticsearchSource : public ISource
{
public:
    ElasticsearchSource(
        std::shared_ptr<ElasticsearchClient> client_,
        SharedHeader sample_block,
        const String & json_column_name)
        : ISource(sample_block)
        , client(std::move(client_))
    {
        hit_columns.index_pos = sample_block->findPositionByName("_index");
        hit_columns.id_pos = sample_block->findPositionByName("_id");
        hit_columns.source_pos = sample_block->findPositionByName(json_column_name);
        if (hit_columns.source_pos)
            hit_columns.source_serialization = sample_block->getByPosition(*hit_columns.source_pos).type->getDefaultSerialization();
    }

    String getName() const override { return "ElasticsearchSource"; }

private:
    Chunk generate() override
    {
        if (!has_data)
            return {};

        MutableColumns columns = getPort().getHeader().cloneEmptyColumns();

        auto response = client->searchIndex(hit_columns);
        while (response->readHit(columns))
        {
        }
        client->finishPage(*response);

        size_t num_rows = response->hitsRead();
        if (num_rows < client->pageSize())
            has_data = false;

        if (num_rows == 0)
            return {};

        return Chunk(std::move(columns), num_rows);
    }

    bool has_data = true;
    ElasticsearchHitColumns hit_columns;
    std::shared_ptr<ElasticsearchClient> client;
};

class ReadFromElasticsearch : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromElasticsearch"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;

    ReadFromElasticsearch(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        SharedHeader source_header_,
        SharedHeader output_header_,
        NamesAndTypesList requested_columns_,
        const ContextPtr & context_,
        ElasticsearchConfiguration config_,
        ElasticsearchSettings settings_,
        size_t num_streams_)
        : SourceStepWithFilter(std::move(output_header_), column_names_, query_info_, storage_snapshot_, context_)
        , source_header(std::move(source_header_))
        , requested_columns(std::move(requested_columns_))
        , source_filter(buildSourceFilter(requested_columns, context->getSettingsRef()[Setting::json_type_escape_dots_in_keys]))
        , es_settings(std::move(settings_))
        , es_config(std::move(config_))
        , max_num_streams(num_streams_)
    {
    }

private:
    SharedHeader source_header;
    NamesAndTypesList requested_columns;
    ElasticsearchSourceFilter source_filter;
    ElasticsearchSettings es_settings;
    ElasticsearchConfiguration es_config;
    ElasticsearchFieldCatalog catalog;
    String pushed_filter;
    const size_t max_num_streams;
};

void ReadFromElasticsearch::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    const auto & settings = context->getSettingsRef();

    String json_column_name = storage_snapshot->metadata->getColumns().getOrdinary().front().name;

    String query = es_config.query;
    if (!pushed_filter.empty())
        query = fmt::format(R"({{"bool":{{"must":[{}],"filter":{}}}}})", es_config.query, pushed_filter);

    auto transport = std::make_shared<const ElasticsearchTransport>(es_config, context);
    auto client = std::make_shared<ElasticsearchClient>(
        std::move(transport), es_config.index, std::move(query), source_filter, es_settings, getFormatSettings(context));
    auto source = std::make_shared<ElasticsearchSource>(std::move(client), source_header, json_column_name);

    source->setStorageLimits(query_info.storage_limits);

    Pipe pipe(std::move(source));

    size_t output_ports = pipe.numOutputPorts();
    const bool parallelize_output = settings[Setting::parallelize_output_from_storages];

    const size_t resize_to = std::min(max_num_streams, build_settings.max_threads);
    if (parallelize_output && output_ports > 0 && output_ports < resize_to)
        pipe.resize(resize_to);

    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<ExtractColumnsTransform>(header, requested_columns);
    });

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

void ReadFromElasticsearch::describeActions(FormatSettings & format_settings) const
{
    const std::string & prefix = format_settings.detail_prefix;

    SourceStepWithFilter::describeActions(format_settings);

    format_settings.out << prefix << "Source: " << formatSourceFilter(source_filter) << '\n';

    if (!pushed_filter.empty())
        format_settings.out << prefix << "Pushed filter: " << pushed_filter << '\n';

    if (!es_config.named_collection_name.empty())
    {
        format_settings.out << prefix << "Named collection: " << es_config.named_collection_name << '\n';
        return;
    }
    format_settings.out << prefix << "Index: " << es_config.index << '\n';
    format_settings.out << prefix << "Query: " << es_config.query << '\n';
}

void ReadFromElasticsearch::describeActions(JSONBuilder::JSONMap & map) const
{
    SourceStepWithFilter::describeActions(map);

    map.add("Source", formatSourceFilter(source_filter));

    if (!pushed_filter.empty())
        map.add("Pushed filter", pushed_filter);

    if (!es_config.named_collection_name.empty())
    {
        map.add("Named collection", es_config.named_collection_name);
        return;
    }
    map.add("Index", es_config.index);
    map.add("Query", es_config.query);
}

void ReadFromElasticsearch::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));
    pushed_filter.clear();

    if (!context->getSettingsRef()[Setting::elasticsearch_filter_pushdown] || !filter_actions_dag)
        return;

    const auto & inputs = filter_actions_dag->getInputs();

    bool need_mapping = false;
    bool do_pushdown = false;
    for (const auto & input : inputs)
    {
        auto column = requested_columns.tryGetByName(input->result_name);

        if (!column)
            continue;

        if (column->name == "_index" || column->name == "_id")
            do_pushdown = true;

        if (column->isSubcolumn() && isObject(column->getTypeInStorage()))
        {
            need_mapping = true;
            do_pushdown = true;
        }

        if (need_mapping && do_pushdown)
            break;
    }

    if (!do_pushdown)
        return;

    if (need_mapping && catalog.empty())
    {
        ElasticsearchTransport transport(es_config, context);
        catalog = fetchElasticsearchFieldCatalog(transport, es_config.index);
    }

    auto filter = translateFilter(*filter_actions_dag, catalog, requested_columns, context);
    if (!filter)
        return;

    pushed_filter = filter->stringify();
}

StorageElasticsearch::StorageElasticsearch(
    const StorageID & table_id_,
    ElasticsearchConfiguration configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment_,
    std::unique_ptr<ElasticsearchSettings> settings_)
    : IStorage(table_id_)
    , storage_settings(std::move(settings_))
    , config(configuration_)
{
    StorageInMemoryMetadata storage_metadata;
    if (columns_.empty())
    {
        storage_metadata.setColumns(getDefaultColumns());
    }
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment_);
    storage_metadata.setVirtuals(createVirtuals());
    storage_metadata.setSettingsChanges(storage_settings->getSettingsChangesQuery());
    setInMemoryMetadata(storage_metadata);
}

void StorageElasticsearch::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context_,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t num_streams)
{
    storage_snapshot->check(column_names);
    auto options = GetColumnsOptions(GetColumnsOptions::Kind::All).withSubcolumns().withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader);
    auto requested_columns = storage_snapshot->getColumnsByNames(options, column_names);

    Names columns_to_read;
    for (const auto & column_name_and_type : requested_columns)
    {
        auto name = column_name_and_type.getNameInStorage();
        if (!std::ranges::contains(columns_to_read, name))
            columns_to_read.push_back(std::move(name));
    }

    auto source_header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(columns_to_read));
    auto output_header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names));

    auto reading = std::make_unique<ReadFromElasticsearch>(
        column_names, query_info, storage_snapshot, std::move(source_header), std::move(output_header), std::move(requested_columns), context_, config, *storage_settings, num_streams);

    query_plan.addStep(std::move(reading));
}

VirtualColumnsDescription StorageElasticsearch::createVirtuals()
{
    VirtualColumnsDescription virtual_columns;

    virtual_columns.addEphemeral("_id", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    virtual_columns.addEphemeral("_index", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);

    return virtual_columns;
}

ColumnsDescription StorageElasticsearch::getDefaultColumns()
{
    NamesAndTypesList names_and_types;

    names_and_types.emplace_back("document", make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));
    return ColumnsDescription(std::move(names_and_types));
}

void StorageElasticsearch::checkColumns(const ColumnsDescription & descriptions)
{
    if (!descriptions.hasOnlyOrdinary())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Elasticsearch table engine does not support MATERIALIZED, ALIAS or EPHEMERAL columns");

    for (const auto * reserved_name : {"_id", "_index"})
        if (descriptions.has(reserved_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column name '{}' is reserved for a virtual column of the Elasticsearch table engine", reserved_name);

    auto columns = descriptions.getOrdinary();
    if (columns.size() > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Elasticsearch table engine requires at most one column, got {}", columns.size());

    if (!columns.empty() && !isObject(columns.front().type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Elasticsearch table engine requires the column type to be JSON, got {}", columns.front().type->getName());
}

void registerStorageElasticsearch(StorageFactory & factory);
void registerStorageElasticsearch(StorageFactory & factory)
{
    factory.registerStorage(
        "Elasticsearch",
        [](const StorageFactory::Arguments & args)
        {
            if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_elasticsearch])
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "The Elasticsearch table engine is disabled. Set `enable_elasticsearch` setting to enable it");

            StorageElasticsearch::checkColumns(args.columns);

            auto settings = std::make_unique<ElasticsearchSettings>();
            settings->loadFromQuery(*args.storage_def);
            settings->sanityCheck();
            auto configuration = ElasticsearchConfiguration::fromArguments(args.engine_args, args.getLocalContext(), &args.table_id);
            return std::make_shared<StorageElasticsearch>(
                args.table_id, std::move(configuration), args.columns, args.constraints, args.comment, std::move(settings));
        },
        elasticsearchSecretArguments(),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::ELASTICSEARCH,
            .named_collection_argument = true,
            .has_builtin_setting_fn = ElasticsearchSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
<BetaBadge/>

The `Elasticsearch` engine allows reading documents from an index in [Elasticsearch](https://www.elastic.co/elasticsearch). Each document is returned as one row: its `_source` is exposed as a single column of the [JSON](/reference/data-types/newjson) type, and the document id and index name are available as virtual columns.

The engine is read-only. Documents are fetched with the `_search` API in pages, using a [point in time](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results#search-after) so that a query sees a consistent snapshot of the index even while it is being modified. If a shard fails, the query fails instead of returning partial results.

Elasticsearch 7.12 or later is required: the engine relies on the point in time API and on the `_shard_doc` sort field. OpenSearch is not supported, because it has no `_shard_doc` field. An older server rejects the first request with an error. Each read gets the Elasticsearch version with a `GET /` request, which requires the corresponding cluster privilege: without it, reading a large index from Elasticsearch 8.2 or later can be very slow. See the [limitations of the `elasticsearch` table function](/reference/functions/table-functions/elasticsearch#limitations).

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name
[(
    name1 JSON
)]
ENGINE = Elasticsearch('url', 'index'[, 'user', 'password'][, query('...')][, key = value, ...])
[SETTINGS keep_alive = 60, page_size = 10000]
```

<Note>
The Elasticsearch integration is in  Beta. Enable it with the [`enable_elasticsearch`](/reference/settings/session-settings/enable#enable_elasticsearch) setting:

```sql
SET enable_elasticsearch = 1;
```
</Note>

The column list is optional. When omitted, the table has a single column `document` of type `JSON`. When specified, it must contain exactly one column, and its type must be `JSON`, optionally with type hints and skip paths. `MATERIALIZED`, `ALIAS` and `EPHEMERAL` columns are not supported, and the names `_id` and `_index` are reserved for the virtual columns.

**Engine parameters**

- `url` — The base URL of the Elasticsearch cluster, for example `https://localhost:9200`. It must be an `http` or `https` URL without credentials, query string or fragment.
- `index` — The index to read. It can also be an alias, a data stream, a comma-separated list, a wildcard pattern, or a date math expression such as `<logs-{now/d}>`, as accepted by the Elasticsearch point in time API. The value is the literal name and must not be URL-encoded. A pattern that matches no index is an error.
- `user`, `password` — Optional credentials for HTTP basic authentication.
- `query('...')` — An optional Elasticsearch [Query DSL](https://www.elastic.co/docs/explore-analyze/query-filter/languages/querydsl) object in JSON that selects the documents to read. It must follow the positional arguments. Default: `{"match_all": {}}`.

The parameters can also be passed as a [named collection](/concepts/features/configuration/server-config/named-collections) with `key = value` overrides. See the [`elasticsearch` table function](/reference/functions/table-functions/elasticsearch#arguments) for the full list of keys and the description of the [authentication methods](/reference/functions/table-functions/elasticsearch#authentication).

**Engine settings**

| Setting      | Default | Description |
|--------------|---------|-------------|
| `keep_alive` | `60`    | How long, in seconds, Elasticsearch keeps the point in time open between two consecutive page requests. |
| `page_size`  | `10000` | The number of documents requested from Elasticsearch per request. Each page becomes one block, so this setting also sets the block size of the read; [`max_block_size`](/reference/settings/session-settings/max#max_block_size) has no effect. Values above the `index.max_result_window` index setting of Elasticsearch (`10000` by default) are rejected by Elasticsearch. Memory use grows with `page_size` and the document size. |

The settings cannot be changed with `ALTER TABLE ... MODIFY SETTING`. To change them, recreate the table.

## Virtual columns {#virtual-columns}

- `_id` — The document id. Type: `String`.
- `_index` — The name of the index the document was read from. Type: `LowCardinality(String)`.

When a query reads only virtual columns, the document `_source` is not requested from Elasticsearch. An index that does not store `_source` (the `_source` field is disabled in its mapping) can be read only through the virtual columns: a query that reads the `JSON` column from such an index fails with an error instead of returning empty documents.

## Filter pushdown {#filter-pushdown}

With `elasticsearch_filter_pushdown = 1`, ClickHouse sends the `WHERE` conditions that it can translate to Elasticsearch, and then applies the full filter again. To see what is sent, run `EXPLAIN actions = 1` and look for `Pushed filter`.

Recommendations:

- We recommend that you specify the types of the fields that you use in filters. ClickHouse does not send a condition on a field without a type, such as `document.level = 'error'`.
- `Nullable` types are usually the best choice, because any field can be missing in an Elasticsearch document. For dates, we recommend `Nullable(DateTime64(3, 'UTC'))`.
- If a field can contain arrays, it is better not to specify a scalar type for it.
- Filter pushdown works best when the matching documents form a continuous range in the order in which Elasticsearch stores them, much longer than `page_size`. Then the query is usually fast even if many documents match. An example is a time range, when the documents were indexed in the order of time.
- If there are many gaps between the matching documents, filter pushdown helps only when few documents match. Otherwise, the query can be many times slower than without pushdown: Elasticsearch stores documents in compressed blocks, and it can decompress the same block again for each document that it returns. The operator does not matter: a condition such as `document.price < 100` can also match documents with many gaps between them.

For example, this table specifies the types of two fields:

```sql
CREATE TABLE logs (document JSON(level Nullable(String), created_at Nullable(DateTime64(3, 'UTC'))))
ENGINE = Elasticsearch('https://localhost:9200', 'logs-*');
```

## Usage example {#usage-example}

```sql
CREATE TABLE logs
ENGINE = Elasticsearch('https://localhost:9200', 'logs-*', 'elastic', 'changeme')
SETTINGS page_size = 5000;

SELECT _index, _id, document.message
FROM logs
WHERE document.level.:String = 'error'
LIMIT 10;
```

Filter on the Elasticsearch side with a Query DSL object:

```sql
CREATE TABLE errors_since_october
ENGINE = Elasticsearch('https://localhost:9200', 'logs-*',
                       query('{"bool": {"filter": [{"term": {"level": "error"}}, {"range": {"@timestamp": {"gte": "2026-10-01T00:00:00Z"}}}]}}'),
                       api_key = '...');
```

Use absolute dates in the `query`: date math such as `now-1h` is evaluated anew for each page, so it can skip documents. See the [limitations of the `elasticsearch` table function](/reference/functions/table-functions/elasticsearch#limitations).

## Related {#related}

- [`elasticsearch` table function](/reference/functions/table-functions/elasticsearch)
)DOCS_MD",
            .syntax ="",
            .related={}
        });
}
}
