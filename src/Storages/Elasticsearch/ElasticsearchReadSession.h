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
#include <base/defines.h>

#include <mutex>
#include <optional>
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

struct ElasticsearchVersion
{
    UInt64 major = 0;
    UInt64 minor = 0;

    /// The server can refuse to return its version.
    [[nodiscard]] bool isKnown() const { return major != 0; }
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
        const ConnectionTimeouts & request_timeouts,
        bool check_query_cancellation = true) const;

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

struct ElasticsearchSlice
{
    size_t slice_number = 0;
    size_t max_num_of_slices = 0;
};

class ElasticsearchReadSession
{
public:
    ElasticsearchReadSession(
        std::shared_ptr<const ElasticsearchTransport> transport_,
        String index_,
        String query_,
        ElasticsearchSourceFilter source_filter_,
        const ElasticsearchSettings & es_settings,
        FormatSettings format_settings_,
        size_t num_sources_);

    ElasticsearchReadSession(const ElasticsearchReadSession &) = delete;
    ElasticsearchReadSession & operator=(const ElasticsearchReadSession &) = delete;

    ~ElasticsearchReadSession();

    /// Returns the total number of rows, if it is known, only to the caller that opened the session.
    std::optional<size_t> open();

    std::optional<ElasticsearchSlice> nextSlice();

    std::unique_ptr<ElasticsearchSearchResponse> searchIndex(const ElasticsearchHitColumns & hit_columns, const Poco::JSON::Array::Ptr & last_sort_values, const ElasticsearchSlice & slice);

    [[nodiscard]] size_t pageSize() const { return page_size; }

    void updatePointInTime(const String & pit_id_);

    std::span<const std::string_view> getSortKeys() const { return sort_keys; }

private:
    void setPointInTime() TSA_REQUIRES(mutex);

    void deletePointInTime() TSA_REQUIRES(mutex);

    std::span<const std::string_view> chooseSortKeys() TSA_REQUIRES(mutex);

    const ElasticsearchVersion & getElasticsearchVersion() TSA_REQUIRES(mutex);

    bool probeSlices() TSA_REQUIRES(mutex);

    String buildSearchBody(Poco::JSON::Object request_body, const String & current_pit_id) const;

    std::mutex mutex;
    std::shared_ptr<const ElasticsearchTransport> transport;
    String index;
    String query;
    ElasticsearchSourceFilter source_filter;
    Poco::JSON::Object prepared_source;
    size_t page_size;
    String pit_id TSA_GUARDED_BY(mutex);
    String pit_keep_alive;
    std::span<const std::string_view> sort_keys;
    FormatSettings format_settings;
    std::optional<ElasticsearchVersion> elasticsearch_version TSA_GUARDED_BY(mutex);
    size_t num_sources = 0;
    size_t max_num_of_slices TSA_GUARDED_BY(mutex) = 0;
    size_t next_slice TSA_GUARDED_BY(mutex) = 0;
    bool opened_session TSA_GUARDED_BY(mutex) = false;
    LoggerPtr log;
};
}
