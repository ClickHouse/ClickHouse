#include "config.h"
#if USE_YTSAURUS
#include <Core/YTsaurus/YTsaurusClient.h>

#include <IO/HTTPCommon.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/ReadHelpers.h>
#include <Formats/formatBlock.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/StringUtils.h>
#include <Core/Settings.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ColumnsDescription.h>
#include <DataTypes/convertYTsaurusDataType.h>

#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Common/ProfileEvents.h>


#include <algorithm>
#include <memory>
#include <ranges>
#include <utility>


namespace ProfileEvents
{
    extern const Event YTsaurusLookupThrottled;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsUInt64 max_http_get_redirects;
}

static String authorizationHeaderValue(std::string_view oauth_token)
{
    return fmt::format("OAuth {}", oauth_token);
}

YTsaurusClient::YTsaurusClient(ContextPtr context_, const ConnectionInfo & connection_info_)
    : context(context_), connection_info(connection_info_), log(getLogger("YTsaurusClient"))
{
    checkHeaders(context, connection_info.oauth_token);
}

void YTsaurusClient::checkHeaders(const ContextPtr & context, std::string_view oauth_token)
{
    HTTPHeaderEntries headers{{"Authorization", authorizationHeaderValue(oauth_token)}};
    context->getHTTPHeaderFilter().checkHeaders(headers);
}

YTsaurusClient::YTsaurusClient(const YTsaurusClient & other)
    : context(other.context)
    , connection_info(other.connection_info)
    , log(getLogger("YTsaurusClient"))
{
}

ReadBufferPtr YTsaurusClient::readTable(const String & cypress_path, const std::pair<size_t, size_t> & rows_range)
{
    YTsaurusQueryPtr read_table_query(new YTsaurusReadTableQuery(cypress_path, rows_range));
    return executeQuery(read_table_query);
}

String YTsaurusClient::startTx(size_t timeout_ms)
{
    YTsaurusQueryPtr start_tx_query(new YTsaurusStartTxQuery(timeout_ms));
    auto read_buff = executeQuery(start_tx_query);
    String res;
    // Generally the result of each YTsaurus query should be json.
    // But... for start_tx query the result always double quoted string.
    readDoubleQuotedString(res, *read_buff);
    return res;
}

void YTsaurusClient::commitTx(const String & transaction_id)
{
    YTsaurusQueryPtr commit_tx_query(new YTsaurusCommitTxQuery(transaction_id));
    executeQuery(commit_tx_query);
}

String YTsaurusClient::lock(const String & cypress_path, const String & transaction_id)
{
    YTsaurusQueryPtr lock_query(new YTsaurusLockQuery(cypress_path, transaction_id));
    auto read_buff = executeQuery(lock_query);
    String res;
    // Generally the result of each YTsaurus query should be json.
    // But... for start_tx query the result always double quoted string.
    readDoubleQuotedString(res, *read_buff);
    return res;
}

String YTsaurusClient::getNodeIdFromLock(const String & lock_id)
{
    String lock_metadata_path = fmt::format("{}/{}/@node_id", LOCKS_STORAGE_CYPRESS_PATH, lock_id);
    YTsaurusQueryPtr get_query(new YTsaurusGetQuery(lock_metadata_path));
    auto read_buff = executeQuery(get_query);
    String res;
    readDoubleQuotedString(res, *read_buff);
    return res;
}

YTsaurusNodeType YTsaurusClient::getNodeType(const String & cypress_path)
{
    auto json_ptr = getNodeMetadata(cypress_path);
    return getNodeTypeFromAttributes(json_ptr);
}


YTsaurusNodeType YTsaurusClient::getNodeTypeFromAttributes(const Poco::JSON::Object::Ptr & json_ptr)
{
    if (!json_ptr->has("type"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect json with yt attributes, no field 'type'.");

    if (json_ptr->getValue<String>("type") == "table" || json_ptr->getValue<String>("type") == "replicated_table")
    {
        if (!json_ptr->has("dynamic"))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect json with yt attributes, no field 'dynamic'.");

        return json_ptr->getValue<bool>("dynamic") ? YTsaurusNodeType::DYNAMIC_TABLE : YTsaurusNodeType::STATIC_TABLE;
    }
    else
    {
        return YTsaurusNodeType::ANOTHER;
    }
}

ReadBufferPtr YTsaurusClient::selectRows(
    const String & cypress_path, const String & column_names_str, const YTsaurusSelectRowsOptions & options)
{
    return executeQuery(std::make_shared<YTsaurusSelectRowsQuery>(cypress_path, column_names_str, options));
}

ReadBufferPtr YTsaurusClient::selectRows(
    const String & cypress_path, const ColumnsWithTypeAndName & columns, const YTsaurusSelectRowsOptions & options)
{
    String columns_names_str;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        columns_names_str += columns[i].name;
        if (i + 1 != columns.size())
            columns_names_str += ", ";
    }
    return selectRows(cypress_path, columns_names_str, options);
}


ReadBufferPtr YTsaurusClient::lookupRows(const String & cypress_path, const Block & lookup_block_input, ThrottlerPtr lookup_throttler)
{
    YTsaurusQueryPtr lookup_rows_query(new YTsaurusLookupRows(cypress_path));
    auto out_callback = [lookup_block_input, this](WriteBuffer & out)
    {
        FormatSettings format_settings;
        format_settings.json.quote_64bit_integers = false;
        auto output_format = context->getOutputFormat("JSONEachRow", out, lookup_block_input.cloneEmpty(), format_settings);
        formatBlock(output_format, lookup_block_input);
    };
    /// The throttler is passed down to `executeQuery` so that every real `lookup_rows` HTTP attempt, including retries
    /// against other http proxies, consumes its own token; otherwise one logical lookup could exceed the limit on failover.
    return executeQuery(lookup_rows_query, std::move(out_callback), lookup_throttler);
}

ReadBufferPtr YTsaurusClient::executeQuery(const YTsaurusQueryPtr & query, const ReadWriteBufferFromHTTP::OutStreamCallback&& out_callback, const ThrottlerPtr & request_throttler)
{
    String last_error = "No HTTP proxies";
    for (size_t num_try = 0; num_try < connection_info.http_proxy_urls.size(); ++num_try)
    {
        size_t url_index = (recently_used_url_index.load(std::memory_order_relaxed) + num_try) % connection_info.http_proxy_urls.size();
        URI host_for_request(connection_info.http_proxy_urls[url_index].c_str());
        try
        {
            if (connection_info.enable_heavy_proxy_redirection && query->isHeavyQuery())
                host_for_request = getHeavyProxyURI(host_for_request);

            const auto api_version = query->getApiVersion().value_or(connection_info.api_version);
            host_for_request.setPath(fmt::format("/api/{}/{}", api_version, query->getQueryName()));

            for (const auto & query_param : query->getQueryParameters())
            {
                host_for_request.addQueryParameter(query_param.name, query_param.value);
            }
            LOG_TRACE(log, "URI {} , query type {}", host_for_request.toString(), query->getQueryName());

            /// `throttle` returns true only when the request was actually blocked (slept) to conform to the rate limit,
            /// so `YTsaurusLookupThrottled` counts requests that were really throttled rather than every request that passed through.
            if (request_throttler && request_throttler->throttle(1))
                ProfileEvents::increment(ProfileEvents::YTsaurusLookupThrottled);

            auto buf = createQueryRWBuffer(host_for_request, out_callback, query->getHTTPMethod(), query->getYsonParameters());
            recently_used_url_index.store(url_index, std::memory_order_relaxed);
            return buf;
        }
        catch (const Exception & e)
        {
            last_error = scrubRequestCredentials(e.displayText(), host_for_request.toString(), {String(connection_info.oauth_token)});
            LOG_WARNING(log, "Error while creating connection with {}, will try to use another http proxy if there are any. Exception: {}",
                connection_info.http_proxy_urls[url_index], last_error);
        }
    }
    throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "All YTsaurus HTTP proxy attempts failed: {}", last_error);
}

YTsaurusClient::URI YTsaurusClient::getHeavyProxyURI(const URI& uri)
{
    URI list_of_proxies_uri(uri);
    list_of_proxies_uri.setPath("/hosts");

    LOG_TRACE(log, "Get list of heavy proxies from path {}", list_of_proxies_uri.toString());
    auto buf = createQueryRWBuffer(list_of_proxies_uri, nullptr, "GET");

    // Make sure that there are no recursive calls
    String json_str;
    readJSONArrayInto(json_str, *buf);

    Poco::JSON::Parser parser;
    auto list_of_proxies = parser.parse(json_str).extract<Poco::JSON::Array::Ptr>();
    if (!list_of_proxies || !list_of_proxies->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't take the list of heavy proxies.");

    URI host;
    host.setScheme(uri.getScheme());
    host.setAuthority(list_of_proxies->getElement<std::string>(0));
    return host;
}


ReadBufferPtr YTsaurusClient::createQueryRWBuffer(
    const URI & uri,
    ReadWriteBufferFromHTTP::OutStreamCallback out_callback,
    const std::string & http_method,
    std::string_view yson_parameters)
{
    std::string output_params = fmt::format("<uuid_mode=text_yql;complex_type_mode=positional;encode_utf8={}>", connection_info.encode_utf8  ?  "true" : "false");
    HTTPHeaderEntries http_headers{
        /// Always use json format for input and output.
        {"Accept", "application/json"},
        {"Content-Type", "application/json"},
        {"Authorization", authorizationHeaderValue(connection_info.oauth_token)},
        {"X-YT-Header-Format", "<format=text>yson"},
        {"X-YT-Output-Format", fmt::format("{}json", output_params)},
    };

    if (!yson_parameters.empty())
    {
        http_headers.emplace_back("X-YT-Input-Format", "yson");
        out_callback = [body = String(yson_parameters)](WriteBuffer & out) { out.write(body.data(), body.size()); };
    }

    Poco::Net::HTTPBasicCredentials creds;
    auto buf = BuilderRWBufferFromHTTP(uri)
                .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                .withMethod(http_method)
                .withSettings(context->getReadSettings())
                .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
                .withHostFilter(&context->getRemoteHostFilter())
                .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                .withOutCallback(out_callback)
                .withHeaders(http_headers)
                .withDelayInit(false)
                .create(creds);

    return ReadBufferPtr(std::move(buf));
}

Poco::Dynamic::Var YTsaurusClient::getMetadata(const String & path)
{
    YTsaurusQueryPtr get_query(new YTsaurusGetQuery(path));
    auto buf = executeQuery(get_query);

    String json_str;

    readStringUntilEOF(json_str, *buf);
    Poco::JSON::Parser parser;
    Poco::Dynamic::Var json = parser.parse(json_str);
    return json;
}

Poco::JSON::Object::Ptr YTsaurusClient::getNodeMetadata(const String & cypress_path)
{
    String attributes_path = cypress_path + "/@";
    auto json = getMetadata(attributes_path);
    return json.extract<Poco::JSON::Object::Ptr>();
}

Poco::Dynamic::Var YTsaurusClient::getNodeAttribute(const String & cypress_path, const String & attribute_name)
{
    String attribute_path = cypress_path + "/@" + attribute_name;
    auto json = getMetadata(attribute_path);
    return json;
}

YTsaurusClient::PaginationInfo YTsaurusClient::getPaginationInfo(const String & path)
{
    const auto node = getNodeMetadata(path);
    PaginationInfo result;
    result.type = getNodeTypeFromAttributes(node);
    if (result.type != YTsaurusNodeType::DYNAMIC_TABLE)
        return result;

    result.id = node->getValue<String>("id");
    const String node_path = "#" + result.id;
    const bool sorted = node->getValue<bool>("sorted");
    if (sorted)
    {
        auto buf = executeQuery(std::make_shared<YTsaurusGenerateTimestampQuery>());
        readIntText(result.timestamp.emplace(), *buf);
        skipWhitespaceIfAny(*buf);
        assertEOF(*buf);
        if (!*result.timestamp)
            throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus returned a zero read timestamp");
    }

    const auto schema = getNodeAttribute(node_path, "schema").extract<Poco::JSON::Object::Ptr>();
    const auto columns = schema ? schema->getArray("$value") : nullptr;
    if (!columns)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Missing schema for YTsaurus table {}", path);

    for (const auto & item : *columns)
    {
        const auto & column = item.extract<Poco::JSON::Object::Ptr>();
        const auto & name = result.column_names.emplace_back(column->getValue<String>("name"));
        if (!column->has("sort_order"))
            continue;

        if (connection_info.encode_utf8 && !std::ranges::all_of(name, isASCII))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Set `encode_utf8` to 0 for YTsaurus pagination with non-ASCII key names");
        if (column->getValue<String>("sort_order") != "ascending")
            throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus pagination requires ascending keys, found column {}", name);
        if (column->getValue<String>("type") == "any")
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "YTsaurus pagination requires scalar key columns, but column {} has type {}",
                name, column->optValue<String>("type_v3", "any"));
        result.key_columns.push_back(name);
    }
    if (sorted != !result.key_columns.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Inconsistent YTsaurus sorting metadata for {}", path);
    if (sorted)
        return result;

    auto tablets = getNodeAttribute(node_path, "tablets").extract<Poco::JSON::Array::Ptr>();
    if (!tablets->size())
        return result;

    auto buf = executeQuery(std::make_shared<YTsaurusGetTabletInfosQuery>(node_path, tablets->size()));
    String json;
    readStringUntilEOF(json, *buf);
    auto ranges = Poco::JSON::Parser().parse(json).extract<Poco::JSON::Object::Ptr>()->getArray("tablets");
    if (!ranges || ranges->size() != tablets->size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected row ranges for {} tablets in YTsaurus table {}", tablets->size(), path);
    result.tablets.reserve(tablets->size());
    for (const auto [info, counts] : std::views::zip(*tablets, *ranges))
    {
        const auto & tablet = info.extract<Poco::JSON::Object::Ptr>();
        if (tablet->getValue<size_t>("index") != result.tablets.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected tablet index in YTsaurus table {}", path);
        const auto & range = counts.extract<Poco::JSON::Object::Ptr>();
        const auto begin = range->getValue<Int64>("trimmed_row_count");
        const auto end = range->getValue<Int64>("total_row_count");
        if (begin < 0 || end < begin)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid YTsaurus tablet row range [{}, {})", begin, end);
        result.tablets.push_back({tablet->getValue<String>("tablet_id"), static_cast<UInt64>(begin), static_cast<UInt64>(end)});
    }
    return result;
}

YTsaurusClient::SchemaDescription YTsaurusClient::getTableSchema(const String & cypress_path)
{
    auto schema = getNodeAttribute(cypress_path, "schema");
    const auto & schema_json = schema.extract<Poco::JSON::Object::Ptr>();

    if (!schema_json->has("$attributes"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "No \"$attributes\" property in yt table schema");

    auto attributes = schema_json->get("$attributes").extract<Poco::JSON::Object::Ptr>();
    if (!attributes->has("strict"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Broken YtSaurus schema json. Missing `strict` field in attributes.");

    bool is_strict = attributes->getValue<bool>("strict");

    // Doesn't make sense to continue, schema isn't strict.
    if (!is_strict)
        return {is_strict, {}};

    if (!schema_json->has("$value"))
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "No \"$value\" property in yt table schema");
    }

    auto columns_array = schema_json->get("$value").extract<Poco::JSON::Array::Ptr>();
    UnorderedMapWithMemoryTracking<String, DataTypePtr> yt_columns;

    for (const auto& yt_column : *columns_array) {
        const auto & yt_column_json = yt_column.extract<Poco::JSON::Object::Ptr>();
        if (!yt_column_json->has("name"))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Broken YtSaurus schema json. Missing `name` field.");

        auto yt_column_name = yt_column_json->getValue<String>("name");
        auto data_type = convertYTSchema(yt_column_json);

        yt_columns.insert({std::move(yt_column_name), data_type});
    }
    return {true, std::move(yt_columns)};
}

bool YTsaurusClient::checkSchemaCompatibility(const String & table_path, const SharedHeader & sample_block, String & reason, bool allow_nullable)
{
    auto yt_schema = getTableSchema(table_path);

    if (!yt_schema.is_strict)
        return true;

    for (const auto & column_type_with_name : sample_block->getColumnsWithTypeAndName())
    {
        auto iter = yt_schema.columns.find(column_type_with_name.name);
        if (iter == yt_schema.columns.end())
        {
            reason = fmt::format("There are no column with name {} in YtSaurus table", column_type_with_name.name);
            return false;
        }
        auto yt_column_type = iter->second;
        if (!isYTSaurusTypesCompatible(column_type_with_name.type, yt_column_type, allow_nullable))
        {
            reason = fmt::format("Column {} types mismatch. YtSaurus converted type {} table column type {}", column_type_with_name.name, yt_column_type->getName(), column_type_with_name.type->getName());
            return false;
        }
    }
    return true;
}

size_t YTsaurusClient::getTableNumberOfRows(const String & table_path)
{
    String lock_metadata_path = fmt::format("{}/@row_count", table_path);
    YTsaurusQueryPtr get_query(new YTsaurusGetQuery(lock_metadata_path));
    auto read_buff = executeQuery(get_query);
    size_t row_count = 0;
    DB::readIntText(row_count, *read_buff);
    return row_count;
}

YTsaurusTableLock::YTsaurusTableLock(YTsaurusClientPtr client_, const String & cypress_path_, size_t transaction_timeout_ms)
    : client(client_)
{
    transaction_id = client->startTx(transaction_timeout_ms);
    lock_id = client->lock(cypress_path_, transaction_id);
    auto node_id = client->getNodeIdFromLock(lock_id);
    node_cypress_path = fmt::format("#{}",node_id);
}

YTsaurusTableLock::~YTsaurusTableLock()
{
    if (!transaction_id.empty())
    {
        try {
            client->commitTx(transaction_id);
        }
        catch (Exception & e)
        {
            LOG_WARNING(getLogger("YTsaurusTableLock"), "Can't commit transaction {}. Leave it. Exception: {}",
                transaction_id, e.displayText());
        }
    }
}

}
#endif
