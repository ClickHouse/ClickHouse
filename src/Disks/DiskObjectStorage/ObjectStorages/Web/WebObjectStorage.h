#pragma once


#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/HTTPHeaderEntries.h>
#include <Poco/URI.h>

#include <list>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace Poco
{
class Logger;
}

namespace DB
{

class WebObjectStorage : public IObjectStorage, public WithContext
{
    friend class MetadataStorageFromStaticFilesWebServer;
    friend class MetadataStorageFromStaticFilesWebServerTransaction;

public:
    struct URL
    {
        String base_url;
        String query_fragment;
    };

    using URLOptions = std::vector<URL>;
    using URLShards = std::vector<URLOptions>;

    /// Without `follow_redirects_`, no request of the object storage follows a redirect, whatever
    /// `max_http_get_redirects` says. It is for a disk whose user was checked for access to its URL only:
    /// a redirect leads the read elsewhere.
    WebObjectStorage(
        const String & url_,
        const String & query_fragment_,
        ContextPtr context_,
        HTTPHeaderEntries headers_ = {},
        size_t max_directories_to_read_ = 0,
        bool follow_redirects_ = true);

    WebObjectStorage(
        URLShards url_shards_,
        ContextPtr context_,
        HTTPHeaderEntries headers_ = {},
        size_t max_directories_to_read_ = 0,
        bool follow_redirects_ = true);

    std::string getName() const override { return "Web"; }

    ObjectStorageType getType() const override { return ObjectStorageType::Web; }

    std::string getCommonKeyPrefix() const override { return getBaseURL(); }

    std::string getDescription() const override { return getBaseURL(); }

    std::string getDataLocation() const override { return getBaseURL(); }

    /// A valid web origin may omit `ETag`, `Content-Length`, and `Last-Modified` altogether,
    /// leaving the metadata with no token to compare object generations by.
    bool supportsObjectGenerationComparison() const override { return false; }

    const String & getBaseURL() const { return url_shards.front().front().base_url; }
    const String & getQueryFragment() const { return url_shards.front().front().query_fragment; }
    const URLShards & getURLShards() const { return url_shards; }
    const HTTPHeaderEntries & getHeaders() const { return headers; }
    [[nodiscard]] bool followsRedirects() const { return follow_redirects; }
    ContextPtr getRequestContext() const;
    ObjectStoragePtr cloneImpl() const override;
    std::vector<String> buildURLs(const std::string & path) const;
    std::vector<String> buildURLs(const std::string & path, size_t shard_index) const;
    static std::string buildURL(const URL & url_option, const std::string & path);

    bool exists(const StoredObject & object) const override;
    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    /// Open the file for write and return WriteBufferFromFileBase object.
    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    void removeObjectIfExists(const StoredObject & object) override;

    void removeObjectsIfExist( /// NOLINT
        const StoredObjects & objects,
        StoredObjects * successful_objects = nullptr) override;

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;
    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;
    ObjectMetadata getObjectMetadata(const RelativePathWithMetadata & path, bool with_tags) const override;
    std::optional<ObjectMetadata> tryGetObjectMetadata(const RelativePathWithMetadata & path, bool with_tags) const override;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void shutdown() override;

    void startup() override;

    String getObjectsNamespace() const override { return ""; }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }

    bool isReadOnly() const override { return true; }

protected:
    [[noreturn]] static void throwNotAllowed();
    bool exists(const std::string & path) const;
    std::string buildURL(const std::string & path) const;

private:
    enum class HeadSupport
    {
        Unknown,
        Supported,
        Unsupported,
    };

    HeadSupport getHeadSupportForOrigin(const Poco::URI & uri) const;
    void setHeadSupportForOrigin(const Poco::URI & uri, HeadSupport support) const;
    size_t getMaxDirectoriesToRead() const;

    /// Normalizes a listed entry to the effective relative path used by `buildURL` (inheriting the
    /// source shard's query/fragment when the entry has none) so that listing deduplication keys
    /// match the objects that are actually read.
    std::string getEffectiveRelativePathForKey(const RelativePathWithMetadata & relative_path) const;

    static constexpr size_t max_head_support_cache_size = 65536;

    const URLShards url_shards;
    const HTTPHeaderEntries headers;
    const size_t max_directories_to_read;
    const bool follow_redirects;
    mutable std::mutex head_support_mutex;
    using HeadSupportLRUList = std::list<std::pair<String, HeadSupport>>;
    using HeadSupportLRUIndex = std::unordered_map<String, HeadSupportLRUList::iterator>;
    mutable HeadSupportLRUList head_support_lru;
    mutable HeadSupportLRUIndex head_support_by_origin;
    LoggerPtr log;
};

}
