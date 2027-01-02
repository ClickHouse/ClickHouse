#pragma once

#include <Core/Names.h>
#include <Core/SettingsEnums.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <base/types.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>

namespace DB
{

struct ObjectStorageQueueSettings;
class WriteBuffer;
class ReadBuffer;

/** The basic parameters of ObjectStorageQueue table engine for saving in ZooKeeper.
 * Lets you verify that they match local ones.
 */
struct ObjectStorageQueueTableMetadata
{
    /// Where the queue reads files from, without credentials. Tables with the same `keeper_path` must have the same
    /// source, because processed files are tracked only by their path.
    struct Source
    {
        String type;
        String endpoint;
        String bucket;
        String path_pattern;
        bool from_named_collection = false;

        [[nodiscard]] bool empty() const { return endpoint.empty(); }
        [[nodiscard]] String getHash() const;
    };

    /// Non-changeable settings.
    const String format_name;
    const String columns;
    const String mode;
    const String last_processed_path;
    const String bucketing_mode;
    const String partitioning_mode;
    const String partition_regex;
    const String partition_component;
    /// Changeable settings.
    std::atomic<ObjectStorageQueueAction> after_processing;
    std::atomic<UInt64> loading_retries;
    std::atomic<UInt64> processing_threads_num;
    std::atomic<UInt64> tracked_files_limit;
    std::atomic<UInt64> tracked_files_ttl_sec;
    std::atomic<UInt64> buckets;

    bool processing_threads_num_changed = false;
    String source_hash;

    /// The scheme of the per-chunk deduplication token (see `ObjectStorageQueueSource::makeDeduplicationToken`).
    /// A token is the identity of a chunk in the deduplication logs of the dependent targets, so a file that is
    /// replayed (after an aborted batch, by another replica) must get the tokens of the scheme its first pass used,
    /// or the rows already inserted would be inserted again. The scheme is therefore fixed when the metadata of the
    /// queue is created in Keeper and is shared by every table on the same `keeper_path`: a queue created before the
    /// scheme was recorded keeps the first one, also after an upgrade. A new queue uses the first one too unless it is
    /// created with `deduplication_token_with_path`: a server that does not know this field ignores it and consumes
    /// the queue with the first scheme, so the default has to stay the one every server agrees on.
    /// `<etag>:<offset>`. Two files with identical bytes may have the same `ETag`, so their chunks collide.
    static constexpr UInt64 DEDUPLICATION_TOKEN_VERSION_ETAG = 1;
    /// `<path length>:<path>:<etag>:<offset>`.
    static constexpr UInt64 DEDUPLICATION_TOKEN_VERSION_PATH_AND_ETAG = 2;
    UInt64 deduplication_token_version = DEDUPLICATION_TOKEN_VERSION_ETAG;

    ObjectStorageQueueTableMetadata(
        const ObjectStorageQueueSettings & engine_settings,
        const ColumnsDescription & columns_,
        const std::string & format_,
        const Source & source);

    ObjectStorageQueueTableMetadata(const ObjectStorageQueueTableMetadata & other)
        : format_name(other.format_name)
        , columns(other.columns)
        , mode(other.mode)
        , last_processed_path(other.last_processed_path)
        , bucketing_mode(other.bucketing_mode)
        , partitioning_mode(other.partitioning_mode)
        , partition_regex(other.partition_regex)
        , partition_component(other.partition_component)
        , after_processing(other.after_processing.load())
        , loading_retries(other.loading_retries.load())
        , processing_threads_num(other.processing_threads_num.load())
        , tracked_files_limit(other.tracked_files_limit.load())
        , tracked_files_ttl_sec(other.tracked_files_ttl_sec.load())
        , buckets(other.buckets.load())
        , source_hash(other.source_hash)
        , deduplication_token_version(other.deduplication_token_version)
    {
    }

    void syncChangeableSettings(const ObjectStorageQueueTableMetadata & other, const NameSet & names)
    {
        if (names.contains("after_processing"))
            after_processing = other.after_processing.load();
        if (names.contains("loading_retries"))
            loading_retries = other.loading_retries.load();
        if (names.contains("processing_threads_num"))
            processing_threads_num = other.processing_threads_num.load();
        if (names.contains("tracked_files_limit"))
            tracked_files_limit = other.tracked_files_limit.load();
        if (names.contains("tracked_file_ttl_sec"))
            tracked_files_ttl_sec = other.tracked_files_ttl_sec.load();
    }

    explicit ObjectStorageQueueTableMetadata(const Poco::JSON::Object::Ptr & json);

    static ObjectStorageQueueTableMetadata parse(const String & metadata_str);

    static ObjectStorageQueueAction actionFromString(const std::string & action);
    static std::string actionToString(ObjectStorageQueueAction action);

    String toString() const;

    ObjectStorageQueueMode getMode() const;
    ObjectStorageQueueBucketingMode getBucketingMode() const;
    ObjectStorageQueuePartitioningMode getPartitioningMode() const;

    void adjustFromKeeper(const ObjectStorageQueueTableMetadata & from_zk);

    void checkEquals(const ObjectStorageQueueTableMetadata & from_zk) const;

    static bool isStoredInKeeper(const std::string & name)
    {
        static const std::unordered_set<std::string_view> settings_names
        {
            "format_name",
            "columns",
            "mode",
            "buckets",
            "last_processed_path",
            "bucketing_mode",
            "partitioning_mode",
            "partition_regex",
            "partition_component",
            "after_processing",
            "loading_retries",
            "processing_threads_num",
            "tracked_files_limit",
            "tracked_file_ttl_sec",
            "tracked_files_ttl_sec",
        };
        return settings_names.contains(name);
    }

    size_t getBucketsNum() const
    {
        if (buckets)
            return buckets;
        return processing_threads_num;
    }

    bool hasTrackedFilesLimit() const { return tracked_files_limit || tracked_files_ttl_sec; }

private:
    void checkImmutableFieldsEquals(const ObjectStorageQueueTableMetadata & from_zk) const;
};


}
