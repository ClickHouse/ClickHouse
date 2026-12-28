#pragma once
#include "config.h"

#if USE_YTSAURUS

#include <Core/YTsaurus/YTsaurusQueries.h>
#include <Core/Block_fwd.h>
#include <Poco/JSON/Object.h>
#include <Storages/ColumnsDescription.h>
#include <Core/Types.h>
#include <IO/ReadBuffer.h>
#include <Common/Logger.h>
#include <Common/SecretString.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context_fwd.h>
#include <Poco/URI.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Parser.h>
#include <IO/ReadWriteBufferFromHTTP.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <atomic>
#include <memory>
#include <unordered_map>
#include <utility>

#include <boost/noncopyable.hpp>

namespace Poco
{
class Logger;
}

namespace DB
{

enum class YTsaurusNodeType : uint8_t
{
    STATIC_TABLE = 0,
    DYNAMIC_TABLE,
    ANOTHER,
};

class YTsaurusClient : private boost::noncopyable
{
public:
    using URI = Poco::URI;
    static const uint16_t HTTP_PROXY_DEFAULT_PORT = 80;

    struct ConnectionInfo
    {
        VectorWithMemoryTracking<String> http_proxy_urls;
        SecretString oauth_token;
        String api_version = "v3";
        bool encode_utf8 = false;
        bool enable_heavy_proxy_redirection = true;
    };

    explicit YTsaurusClient(ContextPtr context_, const ConnectionInfo & connection_info_);

    /// Validates the OAuth token sent in the `Authorization` header with `HTTPHeaderFilter`.
    static void checkHeaders(const ContextPtr & context, std::string_view oauth_token);

    YTsaurusClient(const YTsaurusClient & other);

    const ConnectionInfo & getConnectionInfo() { return connection_info; }

    ReadBufferPtr readTable(const String & cypress_path, const std::pair<size_t, size_t> & rows_range);

    ReadBufferPtr lookupRows(const String & cypress_path, const Block & lookup_block_input, ThrottlerPtr lookup_throttler = nullptr);

    ReadBufferPtr selectRows(const String & cypress_path, const String & column_names_str, const YTsaurusSelectRowsOptions & options);

    ReadBufferPtr selectRows(const String & cypress_path, const ColumnsWithTypeAndName & columns, const YTsaurusSelectRowsOptions & options);

    YTsaurusNodeType getNodeType(const String & cypress_path);

    Poco::Dynamic::Var getNodeAttribute(const String & cypress_path, const String & attribute_name);

    struct PaginationInfo
    {
        struct Tablet
        {
            String id;
            UInt64 begin;
            UInt64 end;
        };

        YTsaurusNodeType type = YTsaurusNodeType::ANOTHER;
        String id;
        Names column_names;
        Names key_columns;
        std::optional<UInt64> timestamp;
        VectorWithMemoryTracking<Tablet> tablets;
    };

    PaginationInfo getPaginationInfo(const String & path);

    String startTx(size_t timeout_ms);

    void commitTx(const String & transaction_id);

    String getNodeIdFromLock(const String & lock_id);

    String lock(const String & cypress_path, const String & transaction_id);

    size_t getTableNumberOfRows(const String& table_path);

    struct SchemaDescription
    {
        bool is_strict;
        UnorderedMapWithMemoryTracking<String, DataTypePtr> columns;
    };

    SchemaDescription getTableSchema(const String & cypress_path);

    bool checkSchemaCompatibility(const String & table_path, const SharedHeader & sample_block, String & reason, bool allow_nullable);
private:
    Poco::JSON::Object::Ptr getNodeMetadata(const String & cypress_path);

    YTsaurusNodeType getNodeTypeFromAttributes(const Poco::JSON::Object::Ptr & json_ptr);

    Poco::Dynamic::Var getMetadata(const String & path);


    ReadBufferPtr createQueryRWBuffer(
        const URI & uri,
        ReadWriteBufferFromHTTP::OutStreamCallback out_callback,
        const std::string & http_method,
        std::string_view yson_parameters = {});
    /// `request_throttler` (if set) is consumed once per actual HTTP attempt, i.e. also for every retry against
    /// another http proxy, so a configured requests-per-second limit holds under proxy failover as well.
    ReadBufferPtr executeQuery(
        const YTsaurusQueryPtr & query, const ReadWriteBufferFromHTTP::OutStreamCallback && out_callback = nullptr, const ThrottlerPtr & request_throttler = nullptr);

    URI getHeavyProxyURI(const URI& uri);

    ContextPtr context;

    const ConnectionInfo connection_info;
    LoggerPtr log;
    /// `CacheDictionary` can call `loadIds` / `loadKeys` concurrently on the same `YTsarususDictionarySource`,
    /// so a single `YTsaurusClient` can be used by several threads at once. This index is only a round-robin hint
    /// for proxy selection, but it must still be accessed atomically to avoid a data race.
    std::atomic<size_t> recently_used_url_index = 0;
    constexpr static String LOCKS_STORAGE_CYPRESS_PATH = "//sys/locks";
};

using YTsaurusClientPtr = std::shared_ptr<YTsaurusClient>;

class YTsaurusTableLock
{
public:
    YTsaurusTableLock(YTsaurusClientPtr client_, const String& cypress_path_, size_t transaction_timeout_ms);
    [[nodiscard]] String getNodePath() const
    {
        return node_cypress_path;
    }
    ~YTsaurusTableLock();
private:
    YTsaurusClientPtr client;
    String transaction_id;
    String lock_id;
    String node_cypress_path;
};

using YTsaurusTableLockPtr = std::shared_ptr<YTsaurusTableLock>;

}

#endif
