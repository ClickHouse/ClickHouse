#pragma once

#include <memory>
#include <Storages/Elasticsearch/ElasticsearchConfiguration.h>
#include <Storages/Elasticsearch/ElasticsearchSearchResponse.h>
#include <Interpreters/Context_fwd.h>
#include <Formats/FormatSettings.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadSettings.h>
#include <Storages/Elasticsearch/ElasticsearchSettings.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Array.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Common/logger_useful.h>

#include <span>
#include <string_view>

namespace DB
{

struct ElasticsearchSourceFilter
{
    enum class Kind
    {
        None,
        All,
        Includes,
    };

    Kind kind = Kind::All;
    Strings includes;
};

class ElasticsearchTransport
{
public:
    ElasticsearchTransport(const ElasticsearchConfiguration &, ContextPtr);

    [[nodiscard]] std::unique_ptr<ReadBuffer> sendRequest(
        const String & method,
        std::string_view path,
        String request_body,
        const ReadSettings & request_read_settings,
        const ConnectionTimeouts & request_timeouts) const;

    [[nodiscard]] std::unique_ptr<ReadBuffer> sendRequest(
        const String & method,
        std::string_view path,
        String request_body) const;

    [[nodiscard]] const ReadSettings & getReadSettings() const { return read_settings; }

    [[nodiscard]] const ConnectionTimeouts & getConnectionTimeouts() const { return timeouts; }

private:
    String url;
    Poco::Net::HTTPBasicCredentials credentials;
    HTTPHeaderEntries auth_headers;
    ContextPtr context;
    ReadSettings read_settings;
    ConnectionTimeouts timeouts;
};

class ElasticsearchClient
{
public:
    ElasticsearchClient(
        std::shared_ptr<const ElasticsearchTransport> transport_,
        String index_,
        String query_,
        ElasticsearchSourceFilter source_filter_,
        const ElasticsearchSettings & es_settings,
        FormatSettings format_settings_);

    ElasticsearchClient(const ElasticsearchClient &) = delete;
    ElasticsearchClient & operator=(const ElasticsearchClient &) = delete;

    ~ElasticsearchClient();

    std::unique_ptr<ElasticsearchSearchResponse> searchIndex(const ElasticsearchHitColumns & hit_columns);

    void finishPage(const ElasticsearchSearchResponse & response);

    [[nodiscard]] size_t pageSize() const { return page_size; }

private:
    void setPointInTime();

    void deletePointInTime();

    std::span<const std::string_view> chooseSortKeys() const;

    std::shared_ptr<const ElasticsearchTransport> transport;
    String index;
    String query;
    ElasticsearchSourceFilter source_filter;
    Poco::JSON::Object prepared_source;
    size_t page_size;
    String pit_id;
    String pit_keep_alive;
    Poco::JSON::Array::Ptr last_sort_values;
    std::span<const std::string_view> sort_keys;
    FormatSettings format_settings;
    LoggerPtr log;
};
}
