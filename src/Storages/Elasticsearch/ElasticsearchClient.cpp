#include <IO/HTTPCommon.h>
#include <Storages/Elasticsearch/ElasticsearchClient.h>
#include <Storages/Elasticsearch/ElasticsearchConfiguration.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteHelpers.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Context.h>

#include <Storages/Elasticsearch/ElasticsearchSettings.h>
#include <base/types.h>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <array>
#include <charconv>

namespace ProfileEvents
{
    extern const Event ElasticsearchPointInTimeCloseFailures;
}

namespace DB
{

namespace ElasticsearchSetting
{
    extern const ElasticsearchSettingsUInt64 page_size;
    extern const ElasticsearchSettingsSeconds keep_alive;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

constexpr std::array<std::string_view, 1> shard_doc_sort_keys = {"_shard_doc"};
constexpr std::array<std::string_view, 2> doc_and_shard_doc_sort_keys = {"_doc", "_shard_doc"};

String responseExcerpt(const Poco::JSON::Object::Ptr & response)
{
    static constexpr size_t max_excerpt_size = 1024;

    std::ostringstream stream; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    response->stringify(stream);
    String excerpt = stream.str();
    if (excerpt.size() > max_excerpt_size)
    {
        excerpt.resize(max_excerpt_size);
        excerpt += "...";
    }
    return excerpt;
}

Poco::JSON::Object::Ptr readJSONObject(ReadBuffer & in)
{
    String data;
    readStringUntilEOF(data, in);
    return parseElasticsearchJSONObject(data);
}

}

ElasticsearchClient::ElasticsearchClient(ElasticsearchSourceFilter source_filter_, ElasticsearchConfiguration config_, ContextPtr context_, const ElasticsearchSettings & es_settings)
    : source_filter(std::move(source_filter_))
    , page_size(es_settings[ElasticsearchSetting::page_size])
    , pit_keep_alive(fmt::format("{}s", es_settings[ElasticsearchSetting::keep_alive].totalSeconds()))
    , config(config_)
    , log(getLogger("ElasticsearchClient"))
    , context(context_)
    , read_settings(context_->getReadSettings())
    , timeouts(ConnectionTimeouts::getHTTPTimeouts(context_->getSettingsRef(), context_->getServerSettings()))
    , format_settings(getFormatSettings(context_))
{
    if (config.auth_kind == ElasticsearchConfiguration::AuthKind::Basic)
    {
        credentials.setUsername(config.user);
        credentials.setPassword(String(config.password));
        context_->getHTTPHeaderFilter().checkBasicCredentials(credentials);
    }
    auth_headers = config.authorizationHeaders();

    if (source_filter.kind == ElasticsearchSourceFilter::Kind::Includes)
    {
        Poco::JSON::Array includes;
        for (const auto & path : source_filter.includes)
            includes.add(path);

        prepared_source.set("includes", includes);
    }
}

ElasticsearchClient::~ElasticsearchClient()
{
    if (pit_id.empty())
        return ;

    try
    {
        deletePointInTime();
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::ElasticsearchPointInTimeCloseFailures);
        tryLogCurrentException(log, "Cannot close Elasticsearch point in time");
    }

}

std::unique_ptr<ElasticsearchSearchResponse> ElasticsearchClient::searchIndex(const ElasticsearchHitColumns & hit_columns)
{
    static constexpr std::string_view search = "_search";
    static constexpr std::string_view parameters = "?allow_partial_search_results=false";

    if (sort_keys.empty())
        sort_keys = chooseSortKeys();

    if (pit_id.empty())
        setPointInTime();

    const auto uri = Poco::URI(fmt::format("{}/{}{}", config.url, search, parameters));

    Poco::JSON::Object request_body;

    request_body.set("size", page_size);

    Poco::JSON::Object point_in_time;
    point_in_time.set("id", pit_id);
    point_in_time.set("keep_alive", pit_keep_alive);

    request_body.set("pit", point_in_time);

    Poco::JSON::Array sort;
    for (const auto key : sort_keys)
    {
        Poco::JSON::Object sort_key;
        sort_key.set(std::string(key), "asc");
        sort.add(sort_key);
    }
    request_body.set("sort", sort);

    if (last_sort_values)
        request_body.set("search_after", last_sort_values);

    request_body.set("track_total_hits", false);

    switch (source_filter.kind)
    {
        case ElasticsearchSourceFilter::Kind::None:
            request_body.set("_source", false);
            break;
        case ElasticsearchSourceFilter::Kind::Includes:
            request_body.set("_source", prepared_source);
            break;
        case ElasticsearchSourceFilter::Kind::All:
            break;
    }

    std::ostringstream body; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    request_body.stringify(body);
    String body_str = std::move(body).str();
    body_str.pop_back();
    body_str += fmt::format(R"(,"query":{}}})", config.query);
    auto buf = sendRequest(Poco::Net::HTTPRequest::HTTP_POST, uri, body_str, read_settings, timeouts);
    return std::make_unique<ElasticsearchSearchResponse>(std::move(buf), hit_columns, format_settings);
}

void ElasticsearchClient::finishPage(const ElasticsearchSearchResponse & response)
{
    pit_id = response.pitId();

    if (response.hitsRead() == 0)
        return;

    Poco::JSON::Array::Ptr sort_values;
    try
    {
        Poco::JSON::Parser parser;
        sort_values = parser.parse(response.lastSort()).extract<Poco::JSON::Array::Ptr>();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse 'sort' of the last Elasticsearch hit: {}", e.displayText());
    }

    bool valid_sort = sort_values && sort_values->size() == sort_keys.size();
    for (unsigned i = 0; valid_sort && i < sort_keys.size(); ++i)
        valid_sort = !sort_values->isNull(i) && sort_values->get(i).isInteger();

    if (!valid_sort)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no valid 'sort' in the last hit: {}", response.lastSort());

    last_sort_values = sort_values;
}

void ElasticsearchClient::setPointInTime()
{
    static constexpr std::string_view point_in_time = "_pit";

    String encoded_index;
    Poco::URI::encode(config.index, "/?#", encoded_index);
    const String parameters = fmt::format("?keep_alive={}&allow_no_indices=false", pit_keep_alive);
    const auto uri = Poco::URI(fmt::format("{}/{}/{}{}", config.url, encoded_index, point_in_time, parameters), /*enable_url_encoding=*/ false);
    auto response_json = readJSONObject(*sendRequest(Poco::Net::HTTPRequest::HTTP_POST, uri, "", read_settings, timeouts));

    validateElasticsearchShards(response_json->getObject("_shards"));

    pit_id = response_json->optValue<String>("id", "");

    if (pit_id.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no PIT ID: {}", responseExcerpt(response_json));

}

void ElasticsearchClient::deletePointInTime()
{
    const auto uri = Poco::URI(fmt::format("{}/_pit", config.url));

    Poco::JSON::Object request_body;
    request_body.set("id", pit_id);

    std::ostringstream body; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    request_body.stringify(body);
    static constexpr size_t close_timeout_sec = 1;

    auto close_read_settings = read_settings;
    close_read_settings.http_settings.max_tries = 1;
    auto close_timeouts = timeouts;
    close_timeouts.withConnectionTimeout(close_timeout_sec).withSendTimeout(close_timeout_sec).withReceiveTimeout(close_timeout_sec);

    auto response = readJSONObject(*sendRequest(Poco::Net::HTTPRequest::HTTP_DELETE, uri, body.str(), close_read_settings, close_timeouts));

    if (!response->optValue<bool>("succeeded", false))
      throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Elasticsearch did not close the point in time");
}

std::span<const std::string_view> ElasticsearchClient::chooseSortKeys() const
{
    const auto uri = Poco::URI(fmt::format("{}/", config.url));

    Poco::JSON::Object::Ptr response;
    try
    {
        response = readJSONObject(*sendRequest(Poco::Net::HTTPRequest::HTTP_GET, uri, "", read_settings, timeouts));
    }
    catch (const HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_FORBIDDEN)
            throw;

        LOG_INFO(log, "Cannot get the Elasticsearch version: the server returned HTTP status {}. Sorting by `_shard_doc` only", static_cast<int>(e.getHTTPStatus()));
        return shard_doc_sort_keys;
    }

    const auto version = response->getObject("version");
    const String number = version ? version->optValue<String>("number", "") : "";

    UInt64 major = 0;
    const char * end = number.data() + number.size();
    const auto [ptr, ec] = std::from_chars(number.data(), end, major);
    if (ec != std::errc() || ptr == end || *ptr != '.')
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no valid version number: {}", responseExcerpt(response));

    std::span<const std::string_view> keys = shard_doc_sort_keys;
    if (major >= 8)
        keys = doc_and_shard_doc_sort_keys;

    LOG_DEBUG(log, "Elasticsearch version {}, sorting by {}", number, fmt::join(keys, ", "));
    return keys;
}

std::unique_ptr<ReadBuffer> ElasticsearchClient::sendRequest(
    const String & method,
    const Poco::URI & uri,
    const String & request_body,
    const ReadSettings & request_read_settings,
    const ConnectionTimeouts & request_timeouts) const
{
    HTTPHeaderEntries headers = auth_headers;
    ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback;
    if (!request_body.empty())
    {
        headers.emplace_back("Content-Type", "application/json");
        out_stream_callback = [request_body](WriteBuffer & os) { writeString(request_body, os); };
    }
    return BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(method)
        .withSettings(request_read_settings)
        .withTimeouts(request_timeouts)
        .withHostFilter(&context->getRemoteHostFilter())
        .withHeaders(headers)
        .withOutCallback(std::move(out_stream_callback))
        .create(credentials);
}

}
