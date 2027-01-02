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
#include <Storages/Elasticsearch/ElasticsearchReadSession.h>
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

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/Documentation.h>
#include <Common/JSONBuilder.h>
#include <Common/ProfileEvents.h>

#include <Storages/StorageFactory.h>

#include <fmt/ranges.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace ProfileEvents
{
    extern const Event ElasticsearchPages;
    extern const Event ElasticsearchReadPageMicroseconds;
    extern const Event ElasticsearchServerTookMilliseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool elasticsearch_filter_pushdown;
    extern const SettingsBool enable_elasticsearch;
    extern const SettingsUInt64 elasticsearch_max_streams;
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool parallelize_output_from_storages;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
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
        std::shared_ptr<ElasticsearchReadSession> session_,
        SharedHeader sample_block,
        const String & json_column_name)
        : ISource(sample_block)
        , es_session(std::move(session_))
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
        while (!isCancelled())
        {
            if (!slice)
            {
                if (auto total_rows = es_session->open())
                    addTotalRowsApprox(*total_rows);

                slice = es_session->nextSlice();

                if (!slice)
                    return {};
            }

            MutableColumns columns = getPort().getHeader().cloneEmptyColumns();

            const size_t read_rows = readPage(columns);

            if (read_rows < es_session->pageSize())
            {
                slice.reset();
                last_sort_values.reset();
            }

            if (read_rows > 0)
                return Chunk(std::move(columns), read_rows);

        }
        return {};
    }

    size_t readPage(MutableColumns & columns);
    [[nodiscard]] Poco::JSON::Array::Ptr parseSort(const String & last_sort) const;

    ElasticsearchHitColumns hit_columns;
    std::shared_ptr<ElasticsearchReadSession> es_session;
    std::optional<ElasticsearchSlice> slice;
    Poco::JSON::Array::Ptr last_sort_values;
};

size_t ElasticsearchSource::readPage(MutableColumns & columns)
{
    ProfileEventTimeIncrement<Microseconds> read_page_time(ProfileEvents::ElasticsearchReadPageMicroseconds);

    auto response = es_session->searchIndex(hit_columns, last_sort_values, *slice);
    while (response->readHit(columns))
    {
    }
    es_session->updatePointInTime(response->pitId());

    ProfileEvents::increment(ProfileEvents::ElasticsearchPages);
    ProfileEvents::increment(ProfileEvents::ElasticsearchServerTookMilliseconds, response->serverTookMilliseconds());

    size_t num_rows = response->hitsRead();

    if (num_rows > 0)
        last_sort_values = parseSort(response->lastSort());

    return num_rows;
}

Poco::JSON::Array::Ptr ElasticsearchSource::parseSort(const String & last_sort) const
{
    Poco::JSON::Array::Ptr sort_values;
    try
    {
        Poco::JSON::Parser parser;
        sort_values = parser.parse(last_sort).extract<Poco::JSON::Array::Ptr>();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse 'sort' of the last Elasticsearch hit: {}", e.displayText());
    }

    const auto sort_keys = es_session->getSortKeys();
    bool valid_sort = sort_values && sort_values->size() == sort_keys.size();
    for (unsigned i = 0; valid_sort && i < sort_keys.size(); ++i)
        valid_sort = !sort_values->isNull(i) && sort_values->get(i).isInteger();

    if (!valid_sort)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no valid 'sort' in the last hit: {}", last_sort);

    return sort_values;
}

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

    const size_t resize_to = std::min<size_t>(max_num_streams, build_settings.max_threads);
    size_t num_streams = std::max<size_t>(1, resize_to);
    if (auto setting_number_of_streams = settings[Setting::elasticsearch_max_streams])
        num_streams = std::min<size_t>(num_streams, setting_number_of_streams);

    auto transport = std::make_shared<const ElasticsearchTransport>(es_config, context);
    auto session = std::make_shared<ElasticsearchReadSession>(
        std::move(transport), es_config.index, std::move(query), source_filter, es_settings, getFormatSettings(context), num_streams);

    Pipes pipes;
    pipes.reserve(num_streams);
    for (size_t i = 0; i < num_streams; ++i)
    {
        auto source = std::make_shared<ElasticsearchSource>(session, source_header, json_column_name);
        source->setStorageLimits(query_info.storage_limits);
        pipes.emplace_back(std::move(source));
    }
    auto pipe = Pipe::unitePipes(std::move(pipes));

    if (context->getSettingsRef()[Setting::parallelize_output_from_storages] && pipe.numOutputPorts() <= resize_to)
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

Elasticsearch 7.12 or later is required: the engine relies on the point in time API and on the `_shard_doc` sort field. OpenSearch is not supported, because it has no `_shard_doc` field. An older server rejects the first request with an error. Each read gets the Elasticsearch version with a `GET /` request, which requires the corresponding cluster privilege: without it, reading a large index from Elasticsearch 8.2 or later can be very slow. See [Limitations](#limitations).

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

| Parameter      | Description |
|----------------|-------------|
| `url`          | The base URL of the Elasticsearch cluster, for example `https://localhost:9200`. It must be an `http` or `https` URL without credentials, query string or fragment. |
| `index`        | The index to read. It can also be an alias, a data stream, a comma-separated list, a wildcard pattern, or a date math expression such as `<logs-{now/d}>`, as accepted by the Elasticsearch point in time API. The value is the literal name and must not be URL-encoded. A pattern that matches no index is an error. |
| `user`         | The user name for HTTP basic authentication (optional). |
| `password`     | The password for HTTP basic authentication (optional, requires `user`). |
| `query('...')` | An Elasticsearch [Query DSL](https://www.elastic.co/docs/explore-analyze/query-filter/languages/querydsl) object in JSON that selects the documents to read (optional). It must follow the positional parameters. Default: `{"match_all": {}}`. |
| `bearer_token` | A token sent as `Authorization: Bearer <token>`, for example an Elasticsearch service account token (optional, only in the `key = value` form). |
| `api_key`      | An Elasticsearch API key, sent as `Authorization: ApiKey <api_key>` (optional, only in the `key = value` form). The value is the base64-encoded `id:api_key` string returned by the create API key API. |

The `url`, `index`, `user` and `password` parameters can also be given in the `key = value` form; positional parameters fill these slots in this order, and specifying a parameter both positionally and as a key (or the same key twice) is an error.

The parameters can also be passed as a [named collection](/concepts/features/configuration/server-config/named-collections) with `key = value` overrides. A named collection can contain the `query` key. To override it, pass `query('...')` or `query = '...'` after the collection name.

**Engine settings**

| Setting      | Default | Description |
|--------------|---------|-------------|
| `keep_alive` | `60`    | How long, in seconds, Elasticsearch keeps the point in time open between two consecutive page requests. |
| `page_size`  | `10000` | The number of documents requested from Elasticsearch per request. Each page becomes one block, so this setting also sets the block size of the read; [`max_block_size`](/reference/settings/session-settings/max#max_block_size) has no effect. Values above the `index.max_result_window` index setting of Elasticsearch (`10000` by default) are rejected by Elasticsearch. Memory use grows with `page_size`, the document size and the number of [parallel streams](#parallel-reading). |

The settings cannot be changed with `ALTER TABLE ... MODIFY SETTING`. To change them, recreate the table.

## Authentication {#authentication}

At most one authentication method can be provided:

1. **Basic authentication**. Pass `user` and `password`.
2. **Bearer token**. Pass `bearer_token`.
3. **API key**. Pass `api_key`.

Without any of them the request is sent anonymously, which only works when security is disabled in Elasticsearch.

Store credentials in a [named collection](/concepts/features/configuration/server-config/named-collections) to avoid specifying them in each query. A permanent table created from a named collection (with the `Elasticsearch` table engine or `CREATE TABLE ... AS elasticsearch(...)`) is registered as a dependency of the collection, so `DROP NAMED COLLECTION` is blocked while the table exists.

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
- Filter pushdown uses the current mapping of the index. If the mapping changed after documents were indexed, for example `ignore_above` was increased or a `.keyword` field was added, Elasticsearch does not index the old documents again, and a filter on this field can skip them. To index them again, run `_update_by_query` in Elasticsearch.
- Filter pushdown works best when the matching documents form a continuous range in the order in which Elasticsearch stores them, much longer than `page_size`. Then the query is usually fast even if many documents match. An example is a time range, when the documents were indexed in the order of time.
- If there are many gaps between the matching documents, filter pushdown helps only when few documents match. Otherwise, the query can be many times slower than without pushdown: Elasticsearch stores documents in compressed blocks, and it can decompress the same block again for each document that it returns. The operator does not matter: a condition such as `document.price < 100` can also match documents with many gaps between them.

For example, this table specifies the types of two fields:

```sql
CREATE TABLE logs (document JSON(level Nullable(String), created_at Nullable(DateTime64(3, 'UTC'))))
ENGINE = Elasticsearch('https://localhost:9200', 'logs-*');
```

## Parallel reading {#parallel-reading}

ClickHouse divides the documents that match the query into [slices](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results#slice-scroll) and reads the slices in parallel. All slices use the same point in time, so the query still sees one consistent snapshot.

The query setting `elasticsearch_max_streams` limits the number of streams. The default is `4`, `1` turns parallel reading off, and `0` sets no separate limit. The number of streams is never larger than [`max_threads`](/reference/settings/session-settings/max#max_threads).

```sql
SELECT count(_id)
FROM logs
SETTINGS elasticsearch_max_streams = 8;
```

Recommendations:

- We recommend that you grant the cluster privilege for the `GET /` request to the user or to the API key. ClickHouse uses this request to find out if the server supports slices. Without the privilege, ClickHouse sends one more search request to find it out, and reading a large index can be very slow. See [Limitations](#limitations).
- Each stream keeps its own page in memory, so memory use grows with the number of streams. More streams also put more load on Elasticsearch.

Parallel reading requires Elasticsearch 7.15 or later. ClickHouse reads in one stream if the server is older.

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

Use a named collection:

```xml
<clickhouse>
    <named_collections>
        <my_elasticsearch>
            <url>https://localhost:9200</url>
            <user>elastic</user>
            <password>changeme</password>
        </my_elasticsearch>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE logs ENGINE = Elasticsearch(my_elasticsearch, index = 'logs');
```

## Limitations {#limitations}

- The engine is read-only; `INSERT` is not supported.
- Only filters are sent to Elasticsearch: the `query` parameter and, with [filter pushdown](#filter-pushdown), some of the `WHERE` conditions. For full-text search, use `query`. Aggregations, sorting, `size`, highlighting and other parts of a search body are not available; use SQL instead.
- Documents are not returned by relevance, and there is no `_score`. With [parallel reading](#parallel-reading), their order is not defined. For example, `query('{"match": ...}')` with `LIMIT 10` returns some 10 matching documents, not the 10 best ones.
- The `JSON` column holds the `_source` of each document. Values that exist only in the index are not available: multi-fields such as `title.keyword`, `copy_to` fields, runtime fields and stored fields.
- Elasticsearch reads a number in a `date` field as milliseconds by default, but ClickHouse reads it as seconds, so the date and the filters on it are wrong. If your documents store dates as integer milliseconds, specify the type `Nullable(DateTime64(3, 'UTC'))` in the `JSON` column and set `input_format_read_datetime_number_as_raw_value = 1`.
- `count()` reads every document; `count(_id)` reads only the document ids.
- `LIMIT 10` still downloads a whole page of `page_size` documents.
- A `knn` query returns up to `k` nearest neighbors from each shard, so an index with several shards returns more than `k` documents. Without `k`, Elasticsearch uses `page_size` as `k`.
- Use absolute dates in `query`. Relative dates such as `now-1h` are evaluated again for each page, so documents near the boundary can be skipped.
- Requires Elasticsearch 7.12 or later. OpenSearch is not supported.
- Each read starts with a `GET /` request to get the Elasticsearch version, which requires the corresponding cluster privilege. If Elasticsearch rejects this request with HTTP status 403, the pages are sorted by `_shard_doc` only. The result is the same, but on Elasticsearch 8.2 and later without the fix of [elasticsearch#155559](https://github.com/elastic/elasticsearch/issues/155559) each page can scan the whole index, so reading a large index becomes very slow. Grant the privilege for `GET /` to the user or to the API key to avoid it.

### Fields with one value or an array {#fields-with-one-value-or-an-array}

Elasticsearch has no array type: `"tags": "a"` and `"tags": ["a", "b"]` are the same field. In ClickHouse, these values have different types, `String` and `Array(Nullable(String))`, and `document.tags = 'a'` fails with an error. Check both types:

```sql
SELECT count()
FROM logs
WHERE document.tags.:String = 'a' OR has(document.tags.:`Array(Nullable(String))`, 'a');
```

To see the types of a field, run `SELECT DISTINCT dynamicType(document.tags) FROM ...`.

Objects work the same way. If `user` is an array of objects in some documents, `document.user.first` is `NULL` there, and only `document.user[].first` returns the values. A query that reads only one form returns fewer rows without an error. Check both forms:

```sql
WHERE document.user.first = 'John' OR has(document.user[].first, 'John')
```

## Related {#related}

- [`elasticsearch` table function](/reference/functions/table-functions/elasticsearch)
)DOCS_MD",
            .syntax ="",
            .related={}
        });
}
}
