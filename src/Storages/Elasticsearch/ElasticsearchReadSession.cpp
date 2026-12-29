#include <IO/HTTPCommon.h>
#include <Storages/Elasticsearch/ElasticsearchReadSession.h>
#include <Storages/Elasticsearch/ElasticsearchConfiguration.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteHelpers.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Context.h>

#include <Storages/Elasticsearch/ElasticsearchSettings.h>
#include <Storages/Elasticsearch/ElasticsearchJSON.h>
#include <base/types.h>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <array>
#include <charconv>
#include <mutex>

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

    String excerpt = response->stringify();
    if (excerpt.size() > max_excerpt_size)
    {
        excerpt.resize(max_excerpt_size);
        excerpt += "...";
    }
    return excerpt;
}

size_t countNumberOfSlices(size_t total_num_of_docs, size_t num_of_shards, size_t num_sources, size_t page_size)
{
    constexpr size_t pages_per_slice = 4ul;

    if (num_sources == 1)
        return 1;

    size_t documents_if_we_counted_them_by_number = std::ceil(total_num_of_docs / (pages_per_slice * page_size));
    size_t the_number_of_pages = std::ceil(total_num_of_docs / page_size);
    size_t max_num_of_slices = std::max(std::max(documents_if_we_counted_them_by_number, the_number_of_pages), 32 * num_sources);

    if (max_num_of_slices > num_of_shards)
        max_num_of_slices = divideRoundUp(max_num_of_slices, num_of_shards) * num_of_shards;
    return max_num_of_slices;
}

}

ElasticsearchTransport::ElasticsearchTransport(const ElasticsearchConfiguration & config_, ContextPtr context_)
    : url(config_.url)
    , auth_headers(config_.authorizationHeaders())
    , context(context_)
    , read_settings(context_->getReadSettings())
    , timeouts(ConnectionTimeouts::getHTTPTimeouts(context_->getSettingsRef(), context_->getServerSettings()))
{
    if (config_.auth_kind == ElasticsearchConfiguration::AuthKind::Basic)
    {
        credentials.setUsername(config_.user);
        credentials.setPassword(String(config_.password));
        context_->getHTTPHeaderFilter().checkBasicCredentials(credentials);
    }
}

std::unique_ptr<ReadBuffer> ElasticsearchTransport::sendRequest(
    const String & method,
    std::string_view path,
    String request_body,
    const ReadSettings & request_read_settings,
    const ConnectionTimeouts & request_timeouts) const
{
    const auto uri = Poco::URI(fmt::format("{}{}", url, path), /*enable_url_encoding=*/ false);
    HTTPHeaderEntries headers = auth_headers;
    ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback;
    if (!request_body.empty())
    {
        headers.emplace_back("Content-Type", "application/json");
        out_stream_callback = [body = std::move(request_body)](WriteBuffer & os) { writeString(body, os); };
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

std::unique_ptr<ReadBuffer> ElasticsearchTransport::sendRequest(
    const String & method,
    std::string_view path,
    String request_body) const
{
    return sendRequest(method, path, std::move(request_body), read_settings, timeouts);
}

ElasticsearchReadSession::ElasticsearchReadSession(
    std::shared_ptr<const ElasticsearchTransport> transport_,
    String index_,
    String query_,
    ElasticsearchSourceFilter source_filter_,
    const ElasticsearchSettings & es_settings,
    FormatSettings format_settings_,
    size_t num_sources_)
    : transport(std::move(transport_))
    , index(std::move(index_))
    , query(std::move(query_))
    , source_filter(std::move(source_filter_))
    , page_size(es_settings[ElasticsearchSetting::page_size])
    , pit_keep_alive(fmt::format("{}s", es_settings[ElasticsearchSetting::keep_alive].totalSeconds()))
    , format_settings(std::move(format_settings_))
    , num_sources(num_sources_)
    , log(getLogger("ElasticsearchReadSession"))
{
    if (source_filter.kind == ElasticsearchSourceFilter::Kind::Includes)
    {
        Poco::JSON::Array includes;
        for (const auto & path : source_filter.includes)
            includes.add(path);

        prepared_source.set("includes", includes);
    }
}

ElasticsearchReadSession::~ElasticsearchReadSession()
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

std::optional<ElasticsearchSlice> ElasticsearchReadSession::nextSlice()
{
    std::lock_guard lock(mutex);
    if (pit_id.empty())
        setPointInTime();

    if (!elasticsearch_version)
    {
        getElasticsearchVersion();

        if (!elasticsearch_version->isKnown())
            /// Do probe
        else
            /// find if we can do slices
    }

    if (!max_num_of_slices)
    {
        static constexpr std::string_view search_path = "/_search?allow_partial_search_results=false";

        if (sort_keys.empty())
            sort_keys = chooseSortKeys();

        Poco::JSON::Object request_body;

        request_body.set("size", 1);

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

        request_body.set("track_total_hits", true);
        request_body.set("_source", false);

        String body_str = request_body.stringify();
        body_str.pop_back();
        body_str += fmt::format(R"(,"query":{}}})", query);

        auto response = readElasticsearchJSONObject(*transport->sendRequest(Poco::Net::HTTPRequest::HTTP_POST, search_path, std::move(body_str)));

        if (response->optValue<bool>("timed_out", false))
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Elasticsearch request timed out");

        const auto shards = response->getObject("_shards");
        validateElasticsearchShards(shards);
        const UInt64 num_of_shards = shards ? shards->optValue<UInt64>("total", 0) : 0;

        const auto hits = response->getObject("hits");
        const auto total = hits ? hits->getObject("total") : Poco::JSON::Object::Ptr();
        const String new_pit_id = response->optValue<String>("pit_id", "");

        if (!total || !total->has("value") || new_pit_id.empty() || num_of_shards == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Elasticsearch response has no total number of hits, PIT ID or number of shards: {}", responseExcerpt(response));

        const UInt64 total_num_of_docs = total->getValue<UInt64>("value");
        pit_id = new_pit_id;

        max_num_of_slices = countNumberOfSlices(total_num_of_docs, num_of_shards, num_sources, page_size);
        LOG_DEBUG(log, "Elasticsearch query matches {} documents in {} shards", total_num_of_docs, num_of_shards);
    }

    if (next_slice >= max_num_of_slices)
        return {};

    return ElasticsearchSlice{next_slice++, max_num_of_slices};
}

std::unique_ptr<ElasticsearchSearchResponse> ElasticsearchReadSession::searchIndex(const ElasticsearchHitColumns & hit_columns, const Poco::JSON::Array::Ptr & last_sort_values)
{
    static constexpr std::string_view search_path = "/_search?allow_partial_search_results=false";

    if (sort_keys.empty())
        sort_keys = chooseSortKeys();

    if (pit_id.empty())
        setPointInTime();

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

    String body_str = request_body.stringify();
    body_str.pop_back();
    body_str += fmt::format(R"(,"query":{}}})", query);
    auto buf = transport->sendRequest(Poco::Net::HTTPRequest::HTTP_POST, search_path, std::move(body_str));
    return std::make_unique<ElasticsearchSearchResponse>(std::move(buf), hit_columns, format_settings);
}

void ElasticsearchReadSession::updatePointInTime(const String & pit_id_)
{
    pit_id = pit_id_;
}

void ElasticsearchReadSession::setPointInTime()
{
    String encoded_index;
    Poco::URI::encode(index, "/?#", encoded_index);
    const String request_path = fmt::format("/{}/_pit?keep_alive={}&allow_no_indices=false", encoded_index, pit_keep_alive);

    auto response_json = readElasticsearchJSONObject(*transport->sendRequest(Poco::Net::HTTPRequest::HTTP_POST, request_path, ""));

    validateElasticsearchShards(response_json->getObject("_shards"));

    pit_id = response_json->optValue<String>("id", "");

    if (pit_id.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no PIT ID: {}", responseExcerpt(response_json));
}

void ElasticsearchReadSession::deletePointInTime()
{
    Poco::JSON::Object request_body;
    request_body.set("id", pit_id);

    String body = request_body.stringify();
    static constexpr size_t close_timeout_sec = 1;

    auto close_read_settings = transport->getReadSettings();
    close_read_settings.http_settings.max_tries = 1;
    auto close_timeouts = transport->getConnectionTimeouts();
    close_timeouts.withConnectionTimeout(close_timeout_sec).withSendTimeout(close_timeout_sec).withReceiveTimeout(close_timeout_sec);

    auto response = readElasticsearchJSONObject(*transport->sendRequest(
        Poco::Net::HTTPRequest::HTTP_DELETE, "/_pit", std::move(body), close_read_settings, close_timeouts));

    if (!response->optValue<bool>("succeeded", false))
        throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Elasticsearch did not close the point in time");
}

const ElasticsearchVersion & ElasticsearchReadSession::getElasticsearchVersion()
{
    if (elasticsearch_version)
        return *elasticsearch_version;

    Poco::JSON::Object::Ptr response;
    try
    {
        response = readElasticsearchJSONObject(*transport->sendRequest(Poco::Net::HTTPRequest::HTTP_GET, "/", ""));
    }
    catch (const HTTPException & e)
    {
        if (e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_FORBIDDEN)
            throw;

        LOG_INFO(log, "Cannot get the Elasticsearch version: the server returned HTTP status {}.", static_cast<int>(e.getHTTPStatus()));
        return elasticsearch_version.emplace();
    }

    const auto version = response->getObject("version");
    const String number = version ? version->optValue<String>("number", "") : "";

    ElasticsearchVersion parsed;
    const char * end = number.data() + number.size();
    const auto [major_end, major_error] = std::from_chars(number.data(), end, parsed.major);
    bool valid_version = major_error == std::errc() && major_end != end && *major_end == '.';
    if (valid_version)
        valid_version = std::from_chars(major_end + 1, end, parsed.minor).ec == std::errc();

    if (!valid_version)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no valid version number: {}", responseExcerpt(response));

    LOG_DEBUG(log, "Elasticsearch version {}", number);
    return elasticsearch_version.emplace(parsed);
}

std::span<const std::string_view> ElasticsearchReadSession::chooseSortKeys()
{
    std::span<const std::string_view> keys = shard_doc_sort_keys;
    if (getElasticsearchVersion().major >= 8)
        keys = doc_and_shard_doc_sort_keys;

    LOG_DEBUG(log, "Sorting by {}", fmt::join(keys, ", "));
    return keys;
}

}
