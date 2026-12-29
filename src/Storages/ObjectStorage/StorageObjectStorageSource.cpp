#include "config.h"

#include <base/pathToString.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <unordered_set>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/FullyQualifiedObjectPath.h>
#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>
#include <Core/Settings.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageParallelListingIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ParallelListingGlobPredicate.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Web/WebObjectStorage.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/ReadSchemaUtils.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/castColumnToRequestedType.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/if.h>
#include <Functions/tuple.h>
#include <Functions/indexHint.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/Archives/createArchiveReader.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Disks/IO/ReadBufferFromWebServer.h>
#include <IO/ReadPipeline.h>
#include <IO/CachedInMemoryReadBufferFromFile.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/Impl/ParquetMetadataCache.h>
#include <Processors/QueryPlan/LazilyReadFromObjectStorage.h>
#include <Processors/Sources/ConstChunkGenerator.h>
#include <Processors/TopKThresholdTracker.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/ExtractColumnsTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/Cache/SchemaCache.h>
#include <Storages/HivePartitioningUtils.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/DataLakes/DeletionVectorTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ComplexTypeSchemaProcessorFunctions.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/VirtualColumnUtils.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/operators.hpp>
#include <boost/functional/hash.hpp>
#include <Common/FailPoint.h>
#include <Poco/String.h>
#include <Common/assert_cast.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/parseGlobs.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#if USE_AWS_S3
#include <IO/S3/Client.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#endif
#if USE_HDFS
#include <Disks/DiskObjectStorage/ObjectStorages/HDFS/HDFSObjectStorage.h>
#endif
#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Storages/ObjectStorage/Azure/Configuration.h>
#endif
#if ENABLE_DISTRIBUTED_CACHE
#include <DistributedCache/DistributedCacheRegistry.h>
#include <DistributedCache/DistributedCacheCommon.h>
#endif

#include <fmt/ranges.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Core/SettingsEnums.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypesNumber.h>

#include <Storages/MergeTree/MarkRange.h>
#include <Interpreters/Cache/QueryConditionCache.h>

#if USE_PARQUET
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>
#endif


namespace ProfileEvents
{
    extern const Event EngineFileLikeReadFiles;
    extern const Event ObjectStorageListedObjects;
    extern const Event ObjectStorageGlobFilteredObjects;
    extern const Event ObjectStorageHiddenFilteredObjects;
    extern const Event ObjectStoragePredicateFilteredObjects;
    extern const Event ObjectStorageReadObjects;
    extern const Event ObjectStorageFinishedObjectsBytes;
    extern const Event QueryConditionCacheHits;
    extern const Event QueryConditionCacheMisses;
    extern const Event ObjectStorageMetadataFetchedForRead;
    extern const Event ObjectStorageMetadataFetchMicroseconds;
    extern const Event ObjectStorageReaderWaitMicroseconds;
    extern const Event ObjectStorageQueryConditionCacheSkippedFiles;
    extern const Event ObjectStorageQueryConditionCacheSkippedRowGroups;
}

namespace CurrentMetrics
{
    extern const Metric StorageObjectStorageThreads;
    extern const Metric StorageObjectStorageThreadsActive;
    extern const Metric StorageObjectStorageThreadsScheduled;
}

namespace DB
{
namespace FailPoints
{
extern const char object_storage_source_pause_before_virtual_columns[];
}

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int LOGICAL_ERROR;
    extern const int FILE_DOESNT_EXIST;
    extern const int TOO_MANY_ROWS;
    extern const int UNSUPPORTED_METHOD;
    extern const int THERE_IS_NO_COLUMN;
}

namespace Setting
{
    extern const SettingsBool enable_url_encoding;
}

namespace
{
    DataTypePtr rowLineageColumnType()
    {
        return makeNullable(make_intrusive<DataTypeInt64>());
    }

    Names getMaterializedRowLineageColumns(
        [[maybe_unused]] const ObjectInfo & object_info,
        [[maybe_unused]] const ReadFromFormatInfo & read_from_format_info,
        [[maybe_unused]] const String & format_name)
    {
        Names result;
#if USE_AVRO
        const auto format = Poco::toLower(format_name);
        const auto * iceberg_info = dynamic_cast<const IcebergDataObjectInfo *>(&object_info);
        /// Without `first_row_id` the row lineage of every row is NULL, also where the data file stores it.
        if ((format != "parquet" && format != "orc" && format != "avro") || !iceberg_info || !iceberg_info->info.first_row_id)
            return result;

        for (const auto * name : {"_row_id", "_last_updated_sequence_number"})
        {
            if (read_from_format_info.requested_virtual_columns.contains(name))
                result.emplace_back(name);
        }
#endif
        return result;
    }

    Map objectAttributesToMap(const ObjectAttributes & attributes)
    {
        Map result;
        for (const auto & [key, value] : attributes)
        {
            Tuple element;
            element.emplace_back(key);
            element.emplace_back(value);
            result.emplace_back(std::move(element));
        }
        return result;
    }

    std::optional<Map> tryGetHeadersFromReadBuffer(const ReadBuffer * read_buffer)
    {
        const auto * metadata_provider = dynamic_cast<const IReadBufferMetadataProvider *>(read_buffer);
        if (!metadata_provider)
            return std::nullopt;

        auto headers = metadata_provider->getMetadata("headers");
        if (!headers.has_value())
            return std::nullopt;

        return headers->safeGet<Map>();
    }

    /// Only `Web` registers `_headers` as the response headers; on other storages it can only be a Hive partition key.
    bool responseHeadersRequested(const StorageObjectStorageConfiguration & configuration, const ReadFromFormatInfo & read_from_format_info)
    {
        return configuration.getType() == ObjectStorageType::Web && read_from_format_info.requested_virtual_columns.contains("_headers");
    }

    bool inputFormatDoesNotReadFile(const String & format_name)
    {
        return Poco::toLower(format_name) == "one";
    }

    String getPathComponentForGlobMatching(const String & path)
    {
        return String(stripQueryAndFragment(path));
    }

    /// Whether the path contains a hidden segment that starts at or past the given offset.
    /// This is the Hive ecosystem convention for staging and marker paths (Hive's
    /// HIDDEN_FILES_PATH_FILTER, Spark, Trino): e.g. `_temporary/`, `.spark-staging-<id>/`,
    /// `_SUCCESS`. Like Spark's `InMemoryFileIndex`, a segment containing '=' is a partition
    /// directory (e.g. `_p=1/` written for a partition column `_p`) and is not hidden.
    /// The offset exempts the segments the user wrote explicitly (see `getHiddenCheckOffset`).
    bool pathHasHiddenSegment(std::string_view path, size_t offset)
    {
        if (offset >= path.size())
            return false;

        /// Segments starting before the offset are exempt, even if the offset is in the middle of one.
        size_t pos = offset;
        if (pos != 0 && path[pos - 1] != '/')
        {
            pos = path.find('/', pos);
            if (pos == std::string_view::npos)
                return false;
            ++pos;
        }

        while (pos < path.size())
        {
            size_t end = path.find('/', pos);
            if (end == std::string_view::npos)
                end = path.size();
            std::string_view segment = path.substr(pos, end - pos);
            if (!segment.empty() && (segment[0] == '_' || segment[0] == '.') && !segment.contains('='))
                return true;
            pos = end + 1;
        }
        return false;
    }

    /// The size of the literal (glob-free) prefix of the glob path. Segments starting within it are
    /// written by the user (or are the table root of the hive partition strategy) and are never treated
    /// as hidden; only segments discovered by the listing past it are checked. This does not depend on
    /// how the listing prefix is cut (a complete directory for HDFS, a partial key prefix for S3), and
    /// works for a table root without a trailing slash (`_root**.parquet`).
    size_t getHiddenCheckOffset(const String & glob_path)
    {
        auto pos = glob_path.find_first_of("*?{");
        return pos == String::npos ? glob_path.size() : pos;
    }

    /// Whether the key has a segment `.`, `..` or an empty one, starting with the segment where the first
    /// wildcard of the glob path is. A wildcard matches them as text, but a storage that is a file system
    /// (`HDFS`, `SFTP`) resolves them instead of taking them for names: `/data/../file` is `/file` there.
    /// So the listings of such a storage never have such a key, while it can name any file.
    bool keyHasDotOrEmptySegmentUnderGlob(std::string_view key, std::string_view glob_path)
    {
        const size_t first_glob_pos = glob_path.find_first_of("*?{");
        if (first_glob_pos == std::string_view::npos)
            return false;

        /// The segments before it are literal: the same in the glob path and in every key that it matches.
        const size_t last_literal_separator = glob_path.rfind('/', first_glob_pos);
        size_t pos = last_literal_separator == std::string_view::npos ? 0 : last_literal_separator + 1;
        if (!key.starts_with(glob_path.substr(0, pos)))
            return true;

        while (true)
        {
            const size_t end = std::min(key.find('/', pos), key.size());
            const std::string_view segment = key.substr(pos, end - pos);
            if (segment.empty() || segment == "." || segment == "..")
                return true;
            if (end == key.size())
                return false;
            pos = end + 1;
        }
    }

    /// Hidden paths are skipped under the per-engine `*_skip_hidden_files` setting, and unconditionally
    /// for the hive partition strategy, which reads its table root by a recursive glob.
    bool shouldSkipHiddenFiles(const StorageObjectStorageQuerySettings & query_settings, const StorageObjectStorageConfiguration & configuration)
    {
        return query_settings.skip_hidden_files
            || configuration.partition_strategy_type == PartitionStrategyFactory::StrategyType::HIVE;
    }

    String getObjectStorageHash(const IObjectStorage & object_storage)
    {
        const String description = object_storage.getDescription();
        return sipHash128String(description.substr(0, description.find('?')) + '\0' + object_storage.getObjectsNamespace());
    }

    /// The identity of the credentials with which `object_storage` reads, for the keys of the caches that answer without a
    /// request, the page cache and the Vortex metadata cache. A reader allowed to list objects but not to read them must
    /// not get what was read with other credentials. `std::nullopt` if it is not known, then a read uses these caches
    /// only after a request with its own credentials. Not used for the page cache of `Web`, whose key has the URLs.
    std::optional<String> getCredentialsIdentity(IObjectStorage & object_storage)
    {
        switch (object_storage.getType())
        {
            case ObjectStorageType::Local:
                /// Read with the permissions of the server.
                return String{};
            case ObjectStorageType::S3:
            {
#if USE_AWS_S3
                auto client = object_storage.tryGetS3StorageClient();
                if (!client)
                    return std::nullopt;
                const auto & client_configuration = client->getClientConfiguration();
                /// A client with its own HTTP client (`gcp_oauth`) authenticates requests outside of the AWS credentials
                /// (with a bearer token), so the identity is not known.
                if (!client_configuration.http_client.empty())
                    return std::nullopt;
                /// Anonymous credentials (`NOSIGN`) are empty, and all such readers share the same identity, unless they
                /// authenticate with headers (`Authorization`, or a key of `SSE-C`), which are also part of the identity.
                const auto credentials = client->getCredentials();
                SipHash hash;
                hash.update(credentials.GetAWSAccessKeyId());
                hash.update('\0');
                hash.update(credentials.GetAWSSecretKey());
                hash.update('\0');
                hash.update(credentials.GetSessionToken());
                hash.update('\0');
                for (const auto & header : client_configuration.extra_headers)
                {
                    hash.update(header.name);
                    hash.update('\0');
                    hash.update(header.value);
                    hash.update('\0');
                }
                return toString(hash.get128());
#else
                return std::nullopt;
#endif
            }
            default:
                return std::nullopt;
        }
    }

    /// Whether `object_storage` reads a version of an object other than the current one (`?versionId=` of `S3`,
    /// the `version_id` argument of `azureBlobStorage`). The caches are keyed on the path and the ETag, and the
    /// metadata from a listing is of the current version, so such a read must not use them.
    bool readsExplicitObjectVersion([[maybe_unused]] const IObjectStorage & object_storage)
    {
#if USE_AWS_S3
        if (const auto * s3_object_storage = dynamic_cast<const S3ObjectStorage *>(&object_storage))
            return !s3_object_storage->getURI().version_id.empty();
#endif
#if USE_AZURE_BLOB_STORAGE
        if (const auto * azure_object_storage = dynamic_cast<const AzureObjectStorage *>(&object_storage))
            return !azure_object_storage->getBlobVersionId().empty();
#endif
        return false;
    }

    /// Whether a read of a `Web` object can be served by any of several URLs (failover options of its URL shard, or all
    /// the URLs if the shard is not known). The metadata (`HEAD`) and the data (`GET`) are each taken from the first
    /// reachable URL, which is not recorded, and a strong ETag identifies the content only within one resource: two
    /// hosts can serve different bytes under the same ETag. So such a read has no identity for the page cache and for
    /// the caches of what is decoded from the object.
    bool webObjectHasSeveralURLs(const RelativePathWithMetadata & object_info, const WebObjectStorage & web_object_storage)
    {
        const auto & url_shards = web_object_storage.getURLShards();
        if (object_info.read_source_index)
        {
            if (*object_info.read_source_index >= url_shards.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid URL shard index: {}", *object_info.read_source_index);
            return url_shards[*object_info.read_source_index].size() > 1;
        }

        size_t num_urls = 0;
        for (const auto & urls : url_shards)
            num_urls += urls.size();
        return num_urls > 1;
    }

#if ENABLE_DISTRIBUTED_CACHE
    /// Whether the cache server can read an object of `object_storage` on a cache miss as the direct read would. Its
    /// connection carries only the endpoint, the credentials and the ETag hash, so it cannot serve reads that rely on
    /// anything else:
    /// - `Web`: it has only the first base URL, without the URL shard of the object and without the headers;
    /// - `S3` with request headers (an `SSE-C` key, `Authorization`): they are not sent to the cache server;
    /// - `S3` with anonymous credentials (`NOSIGN`): the cache server would use its own credentials instead.
    /// `Azure` only if requested explicitly (`table_engine_read_through_distributed_cache = 1`), not by `auto`: the
    /// cache server does not check the ETag of its download, so it could cache a newer generation under the old ETag.
    bool distributedCacheCanServe(IObjectStorage & object_storage, bool requested_explicitly)
    {
        switch (object_storage.getType())
        {
            case ObjectStorageType::S3:
            {
#if USE_AWS_S3
                auto client = object_storage.tryGetS3StorageClient();
                if (!client)
                    return false;
                if (!client->getClientConfiguration().extra_headers.empty())
                    return false;
                return !client->getCredentials().GetAWSAccessKeyId().empty() || !client->getGCSOAuthToken().empty();
#else
                return false;
#endif
            }
            case ObjectStorageType::Azure:
                return requested_explicitly;
            case ObjectStorageType::Web:
                return false;
            default:
                return true;
        }
    }
#endif

    /// The identity of a `Web` object for the caches. Its path is relative to the base URLs, and the response can depend on
    /// the headers (e.g. credentials), so both are part of it: the same path with the same `ETag` from another origin or
    /// for another user can have different contents.
    String getWebObjectIdentity(const RelativePathWithMetadata & object_info, const WebObjectStorage & web_object_storage)
    {
        const auto & url_shards = web_object_storage.getURLShards();

        SipHash hash;

        /// The readers parse the URL of the object with `enable_url_encoding` of the request context (with it, an encoded
        /// slash `%2F` in the path is decoded into a path separator), so the same path can name different resources.
        const bool enable_url_encoding = web_object_storage.getRequestContext()->getSettingsRef()[Setting::enable_url_encoding];
        hash.update(enable_url_encoding);
        hash.update('\0');

        auto hash_urls = [&](const WebObjectStorage::URLOptions & urls)
        {
            for (const auto & url : urls)
            {
                hash.update(url.base_url);
                hash.update('\0');
                hash.update(url.query_fragment);
                hash.update('\0');
            }
            hash.update('\1');
        };

        if (object_info.read_source_index)
        {
            if (*object_info.read_source_index >= url_shards.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid URL shard index: {}", *object_info.read_source_index);
            hash_urls(url_shards[*object_info.read_source_index]);
        }
        else
        {
            for (const auto & urls : url_shards)
                hash_urls(urls);
        }

        for (const auto & header : web_object_storage.getHeaders())
        {
            hash.update(header.name);
            hash.update('\0');
            hash.update(header.value);
            hash.update('\0');
        }

        return fmt::format("web:{}:{}", toString(hash.get128()), object_info.getPath());
    }

    String getPageCachePathForObjectStorage(
        const RelativePathWithMetadata & object_info, const ObjectStoragePtr & object_storage, const String & credentials_identity)
    {
        if (object_storage->getType() != ObjectStorageType::Web)
            return fmt::format("s3:{}:{}:{}", getObjectStorageHash(*object_storage), credentials_identity, object_info.getPath());
        return getWebObjectIdentity(object_info, assert_cast<const WebObjectStorage &>(*object_storage));
    }

    MarkRanges unmatchedRowGroupRanges(const std::unordered_set<size_t> & matched_row_groups, size_t total_row_groups)
    {
        MarkRanges unmatched_ranges;
        for (size_t i = 0; i < total_row_groups; ++i)
        {
            if (matched_row_groups.contains(i))
                continue;
            if (!unmatched_ranges.empty() && unmatched_ranges.back().end == i)
                ++unmatched_ranges.back().end;
            else
                unmatched_ranges.push_back({UInt64(i), UInt64(i + 1)});
        }
        return unmatched_ranges;
    }
}

FileCacheKey getObjectStorageFileCacheKey(const IObjectStorage & object_storage, const String & path, const String & content_token)
{
    SipHash hash;
    hash.update(getObjectStorageHash(object_storage));
    hash.update(path);
    hash.update(content_token);
    return FileCacheKey::fromKey(hash.get128());
}

namespace Setting
{
    extern const SettingsUInt64 max_download_buffer_size;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsBool use_cache_for_count_from_files;
    extern const SettingsString filesystem_cache_name;
    extern const SettingsUInt64 filesystem_cache_boundary_alignment;
    extern const SettingsBool use_iceberg_partition_pruning;
    extern const SettingsBool cluster_function_process_archive_on_multiple_nodes;
    extern const SettingsBoolAuto table_engine_read_through_distributed_cache;
    extern const SettingsUInt64 s3_path_filter_limit;
    extern const SettingsBool use_parquet_metadata_cache;
    extern const SettingsBool use_vortex_metadata_cache;
    extern const SettingsBool use_columns_cache;
    extern const SettingsBool enable_reads_from_columns_cache;
    extern const SettingsBool log_queries;
    extern const SettingsBool s3_validate_etag_on_read;
    extern const SettingsBool azure_validate_etag_on_read;
}

/// Upper bound on the effective `s3_list_object_parallelism`. The setting comes straight from the user
/// and becomes the size (and queue size) of the per-iterator `S3_LIST_POOL` thread pool, so an absurd
/// value (e.g. set by mistake or a fuzzer) would otherwise try to grab the entire global thread pool for
/// a single listing — starving the rest of the server — and overflow the buffered-keys bound derived from
/// it. No real workload needs more than a few dozen parallel listing streams, so we clamp to a generous
/// cap rather than reject the query, keeping the setting a pure performance knob.
static constexpr size_t MAX_LIST_OBJECT_PARALLELISM = 1000;

/// Upper bound on the page size of the parallel listing. `list_object_keys_size` is not validated, yet it
/// feeds the buffered-key cap (`page_size * parallelism * 2`) and the a-priori page byte bound, so an absurd
/// value (e.g. set by a fuzzer) would overflow them. Listing services never return pages this large
/// (`ListObjectsV2` returns at most 1000 keys, and the request narrows `MaxKeys` to `int`), so clamping
/// both the requested page size and the derived caps loses nothing. The requests that the parallel listing
/// shares with the serial one (the pages it starts with) are not clamped: they are sent as the serial
/// listing sends them, so that they are allowed wherever the serial listing is.
static constexpr size_t MAX_LIST_OBJECT_KEYS_SIZE = 10000;

static void logIcebergFileStats(const ObjectInfoPtr & object_info, const LoggerPtr & log)
{
#if USE_AVRO
    if (auto iceberg_object = std::dynamic_pointer_cast<IcebergDataObjectInfo>(object_info))
    {
        const auto & info = iceberg_object->info;
        if (info.record_count.has_value())
            LOG_TEST(log, "Iceberg record_count for '{}': {}", object_info->getPath(), *info.record_count);
        if (info.file_size_in_bytes.has_value())
            LOG_TEST(log, "Iceberg file_size_in_bytes for '{}': {}", object_info->getPath(), *info.file_size_in_bytes);
    }
#else
    UNUSED(object_info);
    UNUSED(log);
#endif
}

/// Whether reading this object goes through row-level delete transformers (Iceberg
/// position/equality deletes, Delta Lake deletion vectors). The count-from-files cache
/// is keyed only by the file path and its modification time, but delete files change the
/// number of rows the file contributes WITHOUT touching the file itself, so both
/// directions are unsafe: a count cached before a delete resurfaces deleted rows, and a
/// count cached after it goes stale once the deletes are compacted away. Such files must
/// neither use nor populate the cache.
static bool hasAttachedDeletes(const ObjectInfo & object_info)
{
#if USE_AVRO
    if (const auto * iceberg_object = dynamic_cast<const IcebergDataObjectInfo *>(&object_info))
    {
        if (iceberg_object->info.hasPositionDeletes() || !iceberg_object->info.equality_deletes_objects.empty())
            return true;
    }
#endif
    if (!object_info.data_lake_metadata)
        return false;
    const auto & metadata = *object_info.data_lake_metadata;
    return (metadata.excluded_rows && metadata.excluded_rows->size() > 0) || metadata.selected_rows;
}

/// The schema transform of a data lake object outputs whole columns, but the query can request subcolumns
/// (e.g. `struct_col.field`), which are extracted from the columns in storage that the transform outputs. A column
/// in storage can be a subcolumn itself (e.g. `t.x` for `t.x.null`). Passes it through if the format reader reads it by
/// itself (it is in `input_header`, the header of the input of the transform), otherwise extracts it from the column that
/// the transform outputs: e.g. the format reads only `t` if the query needs both `t` and `t.x`.
static void addRequestedSubcolumns(
    ActionsDAG & dag, const NamesAndTypesList & requested_columns, const Block & input_header, const ContextPtr & context)
{
    /// Several requested subcolumns can be extracted from the same subcolumn the format reads, which can be requested too.
    auto get_or_add_input = [&dag](const String & name, const DataTypePtr & type) -> const ActionsDAG::Node &
    {
        for (const auto * input : dag.getInputs())
            if (input->result_name == name)
                return *input;
        return dag.addInput(name, type);
    };

    /// Finds the column with the longest name that is a prefix of `name` and has such a subcolumn.
    auto find_longest_prefix = [](const String & name, size_t min_size, const auto & columns, auto get_name, auto get_type)
    {
        decltype(&*columns.begin()) result = nullptr;
        size_t result_size = min_size;
        for (const auto & column : columns)
        {
            const String & column_name = get_name(column);
            if (column_name.size() < result_size || (result && column_name.size() == result_size)
                || name.size() <= column_name.size() + 1 || !name.starts_with(column_name) || name[column_name.size()] != '.')
                continue;
            if (!get_type(column)->tryGetSubcolumnType(name.substr(column_name.size() + 1)))
                continue;
            result = &column;
            result_size = column_name.size();
        }
        return result;
    };

    for (const auto & requested_column : requested_columns)
    {
        const String name = requested_column.getNameInStorage();
        const DataTypePtr & type = requested_column.getTypeInStorage();
        if (dag.tryFindInOutputs(name))
            continue;

        /// A subcolumn can come as an ordinary column named by its full name.
        const auto * const * storage_column_ptr = find_longest_prefix(
            name, 0, dag.getOutputs(),
            [](const ActionsDAG::Node * node) -> const String & { return node->result_name; },
            [](const ActionsDAG::Node * node) { return node->result_type; });
        if (!storage_column_ptr)
            continue;

        const ActionsDAG::Node * source = *storage_column_ptr;
        if (source->type == ActionsDAG::ActionType::INPUT)
        {
            if (input_header.has(name))
            {
                dag.getOutputs().push_back(&get_or_add_input(name, type));
                continue;
            }

            /// The format can read a subcolumn of the column that the transform passes through instead of the
            /// whole column, e.g. `t.x` for `t.x.null`: extract the subcolumn from the longest one it reads.
            const auto * read_subcolumn = find_longest_prefix(
                name, source->result_name.size() + 1, input_header,
                [](const ColumnWithTypeAndName & column) -> const String & { return column.name; },
                [](const ColumnWithTypeAndName & column) { return column.type; });
            if (read_subcolumn)
                source = &get_or_add_input(read_subcolumn->name, read_subcolumn->type);
        }

        const String subcolumn_name = name.substr(source->result_name.size() + 1);
        auto string_type = make_intrusive<DataTypeString>();
        const auto & subcolumn_name_node = dag.addColumn(string_type->createColumnConst(1, subcolumn_name), string_type, subcolumn_name);
        dag.getOutputs().push_back(&dag.addFunction(
            FunctionFactory::instance().get("getSubcolumn", context), {source, &subcolumn_name_node}, name));
    }
}

/// An identity value to inject into one column.
struct IdentitySubstitution
{
    /// The tuple element path inside the column (empty = the whole column).
    const Names * path;
    const Field * value;
    /// The type of the value in the lake, nullptr if unknown.
    DataTypePtr lake_type;
};

using IdentitySubstitutions = std::vector<IdentitySubstitution>;

/// Whether `path` addresses an element of a named tuple, possibly Nullable, at every level of `type`.
static bool identityPathIsAddressable(const IDataType & type, const Names & path)
{
    const IDataType * current = &type;
    for (const auto & segment : path)
    {
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(current))
            current = nullable_type->getNestedType().get();
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(current);
        if (!tuple_type || !tuple_type->hasExplicitNames())
            return false;
        const auto position = tuple_type->tryGetPositionByName(segment);
        if (!position)
            return false;
        current = tuple_type->getElement(*position).get();
    }
    return true;
}

/// Match identity values to available columns; `find_column_type` returns nullptr for an absent one.
static std::unordered_map<std::string_view, IdentitySubstitutions> collectIdentitySubstitutions(
    const std::vector<Iceberg::IdentityPartitionColumn> & identity_partition_columns,
    const DataTypes & lake_types,
    const std::function<const DataTypePtr *(const String &)> & find_column_type)
{
    std::unordered_map<std::string_view, IdentitySubstitutions> by_column;
    for (size_t i = 0; i < identity_partition_columns.size(); ++i)
    {
        const auto & column = identity_partition_columns[i];
        for (const auto & [column_name, path] : column.injection_sites)
        {
            const DataTypePtr * type = find_column_type(column_name);
            if (type && identityPathIsAddressable(**type, path))
                by_column[column_name].push_back({&path, &column.value, i < lake_types.size() ? lake_types[i] : nullptr});
        }
    }
    /// A non-NULL value makes its struct present, which a NULL value of another field of the struct depends on.
    for (auto & [_, substitutions] : by_column)
        std::ranges::stable_partition(substitutions, [](const auto & substitution) { return !substitution.value->isNull(); });
    return by_column;
}

#if USE_AVRO
/// The type that the schema of the lake gives to an identity value, nullptr if the schema does not have the field.
static DataTypePtr getIdentityPartitionLakeType(const Iceberg::IdentityPartitionColumn & column, const NamesAndTypesList & lake_columns)
{
    if (column.injection_sites.empty())
        return nullptr;

    /// The last site starts at the top-level column.
    const auto & [column_name, path] = column.injection_sites.back();
    const auto lake_column = lake_columns.tryGetByName(column_name);
    if (!lake_column)
        return nullptr;

    DataTypePtr type = lake_column->type;
    bool inside_nullable = false;
    for (const auto & segment : path)
    {
        inside_nullable |= type->isNullable();
        const auto nested_type = removeNullable(type);
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested_type.get());
        const auto position = tuple_type ? tuple_type->tryGetPositionByName(segment) : std::nullopt;
        if (!position)
            return nullptr;
        type = tuple_type->getElement(*position);
    }
    return inside_nullable ? makeNullableSafe(type) : type;
}
#endif

/// A value taken as another type without a conversion would be wrong: a `Date` is a day count, which as a `String`
/// would be that number instead of the date.
static const ActionsDAG::Node & addIdentityPartitionConstant(
    ActionsDAG & dag,
    const String & name,
    const IdentitySubstitution & substitution,
    const DataTypePtr & target_type,
    const RequestedTypeCastSettings & cast_settings)
{
    const Field & value = *substitution.value;
    if (!substitution.lake_type || substitution.lake_type->equals(*target_type))
        return dag.addColumn(target_type->createColumnConst(0, value), target_type, name);

    /// The same rule as for a NULL that the reader finds in the file. Without the setting, the cast below throws.
    if (value.isNull() && !canContainNull(*target_type) && cast_settings.null_as_default)
        return dag.addColumn(target_type->createColumnConstWithDefaultValue(0), target_type, name);

    ColumnWithTypeAndName converted{
        substitution.lake_type->createColumnConst(1, value)->convertToFullColumnIfConst(), substitution.lake_type, name};
    castColumnToRequestedType(converted, target_type, cast_settings);
    return dag.addColumn(ColumnConst::create(converted.column->convertToFullColumnIfConst(), 0), target_type, name);
}

/// `node` with the element at `path` replaced by the value of `substitution`. The structs on the path lose their element
/// names, and the element can become Nullable.
static const ActionsDAG::Node & replaceIdentityElement(
    ActionsDAG & dag,
    const ActionsDAG::Node & node,
    const Names & path,
    const IdentitySubstitution & substitution,
    const RequestedTypeCastSettings & cast_settings)
{
    if (path.empty())
    {
        /// A NULL that the declared type rejects is an error only in the rows where the struct itself is not NULL.
        const auto nullable_type = makeNullableOrLowCardinalityNullableSafe(node.result_type);
        if (substitution.value->isNull() && !cast_settings.null_as_default && isNullableOrLowCardinalityNullable(nullable_type))
            return dag.addColumn(nullable_type->createColumnConst(0, Field()), nullable_type, node.result_name);
        return addIdentityPartitionConstant(dag, node.result_name, substitution, node.result_type, cast_settings);
    }

    const bool is_nullable = node.result_type->isNullable();
    const auto & tuple = is_nullable ? dag.addFunction(FunctionFactory::instance().get("assumeNotNull", nullptr), {&node}, {}) : node;
    const auto & tuple_type = assert_cast<const DataTypeTuple &>(*tuple.result_type);
    const size_t position = tuple_type.getPositionByName(path.front());
    const Names deeper(path.begin() + 1, path.end());
    auto tuple_element_builder = FunctionFactory::instance().get("tupleElement", nullptr);

    ActionsDAG::NodeRawConstPtrs elements;
    elements.reserve(tuple_type.getElements().size());
    for (size_t i = 0; i != tuple_type.getElements().size(); ++i)
    {
        const auto & element_name = tuple_type.getElementNames()[i];
        auto element_name_type = make_intrusive<DataTypeString>();
        const auto & element_name_constant
            = dag.addColumn(element_name_type->createColumnConst(1, element_name), element_name_type, "'" + element_name + "'");
        const auto & element = dag.addFunction(tuple_element_builder, {&tuple, &element_name_constant}, {});
        elements.push_back(
            i == position ? &replaceIdentityElement(dag, element, deeper, substitution, cast_settings) : &element);
    }

    FunctionOverloadResolverPtr tuple_builder = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTuple>());
    const auto * result = &dag.addFunction(tuple_builder, std::move(elements), {});

    /// A non-NULL value makes the struct present in every row. With a NULL one the struct itself can be NULL.
    if (is_nullable && substitution.value->isNull())
    {
        const auto & is_null = dag.addFunction(FunctionFactory::instance().get("isNull", nullptr), {&node}, {});
        result = &dag.addFunction(
            createInternalFunctionIfOverloadResolver(
                /*use_variant_as_common_type=*/ false, /*allow_lossy_numeric_supertype=*/ false, /*use_low_cardinality_optimisation=*/ false),
            {&is_null, &node, result},
            {});
    }
    return *result;
}

/// Rebuild `node` with the element at `path` replaced by the value of `substitution`; `path` must be addressable.
static const ActionsDAG::Node & addIdentityElementReplacement(
    ActionsDAG & dag,
    const ActionsDAG::Node & node,
    const Names & path,
    const IdentitySubstitution & substitution,
    const RequestedTypeCastSettings & cast_settings)
{
    if (path.empty())
        return addIdentityPartitionConstant(dag, node.result_name, substitution, node.result_type, cast_settings);

    /// The rebuilt structs have no element names, so this cast matches the elements by position.
    const auto & replaced = replaceIdentityElement(dag, node, path, substitution, cast_settings);
    return dag.addCast(replaced, node.result_type, node.result_name, nullptr);
}

/// The name mapping belongs to the table state the query reads, not to the schema a file was written with.
static void setNameMappingOfQuery(ColumnMapper & mapper, const FormatFilterInfo & query_filter_info)
{
    const auto & query_mapper = query_filter_info.current_schema_column_mapper
        ? query_filter_info.current_schema_column_mapper
        : query_filter_info.column_mapper;
    if (query_mapper)
        mapper.setIcebergNameMapping(query_mapper->getIcebergNameMapping());
}

static bool readsIdentityPartitionColumn(
    const ActionsDAG & dag, const std::vector<Iceberg::IdentityPartitionColumn> & identity_partition_columns)
{
    if (identity_partition_columns.empty())
        return false;

    const auto required = dag.getRequiredColumns();
    auto find_required = [&](const String & name) -> const DataTypePtr *
    {
        auto it = std::ranges::find_if(required, [&](const auto & column) { return column.name == name; });
        return it == required.end() ? nullptr : &it->type;
    };
    return !collectIdentitySubstitutions(identity_partition_columns, /*lake_types=*/ {}, find_required).empty();
}

/// True when `header` gives a column of the row-level or PREWHERE filter another type than the filter was planned on.
static bool filtersReadRetypedColumns(
    const Block & header,
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info)
{
    auto any_retyped = [&](const ActionsDAG & dag)
    {
        for (const auto & required : dag.getRequiredColumns())
        {
            const auto * elem = header.findByName(required.getNameInStorage());
            if (elem && !elem->type->equals(*required.getTypeInStorage()))
                return true;
        }
        return false;
    };

    return (row_level_filter && any_retyped(row_level_filter->actions))
        || (prewhere_info && any_retyped(prewhere_info->prewhere_actions));
}

/// The type `header` gives `name`, which can be a subcolumn of one of its columns (`t.x`), or null if it gives none.
static DataTypePtr tryGetColumnOrSubcolumnType(const Block & header, const String & name)
{
    if (const auto * column = header.findByName(name))
        return column->type;
    for (const auto & [parent, subcolumn] : Nested::getAllColumnAndSubcolumnPairs(name))
        if (const auto * column = header.findByName(parent))
            if (auto type = column->type->tryGetSubcolumnType(subcolumn))
                return type;
    return nullptr;
}

/// True when pruning by `dag` can discard matching rows: a bound is compared at the type the lake gives the column now,
/// which can order values differently, and the bounds leave out the NULLs that a non-nullable type reads as its default.
/// A column that the lake no longer has is unsafe while the reader can still bind it, which `file_types` tells.
static bool filterCannotPruneAgainst(const Block & current_types, const Block & file_types, const ActionsDAG & dag)
{
    auto comparable_type = [](const DataTypePtr & type) { return removeNullable(removeLowCardinality(type)); };
    for (const auto & required : dag.getRequiredColumns())
    {
        if (const auto current_type = tryGetColumnOrSubcolumnType(current_types, required.name))
        {
            if (!comparable_type(current_type)->equals(*comparable_type(required.type))
                || (canContainNull(*current_type) && !canContainNull(*required.type)))
                return true;
        }
        else if (tryGetColumnOrSubcolumnType(file_types, required.name))
            return true;
    }
    return false;
}

/// Whether the reader of the format gives a requested column that the file lacks its default instead of throwing.
static bool allowsMissingColumns(const String & format_name, const FormatSettings & format_settings)
{
    const auto format = Poco::toLower(format_name);
    if (format == "parquet")
        return format_settings.parquet.allow_missing_columns;
    if (format == "orc")
        return format_settings.orc.allow_missing_columns;
    if (format == "avro")
        return format_settings.avro.allow_missing_fields;
    return true;
}

/// Whether the reader of the format matches names in any case. A column mapper finds the columns by their ids instead,
/// which leaves only the elements of a tuple in ORC to be matched by name.
static bool matchesNamesInAnyCase(const String & format_name, const FormatSettings & format_settings, bool has_column_mapper)
{
    const auto format = Poco::toLower(format_name);
    if (format == "orc")
        return format_settings.orc.case_insensitive_column_matching;
    return format == "parquet" && !has_column_mapper && format_settings.parquet.case_insensitive_column_matching;
}

/// The settings with which the reader of the format converts a column to the requested type. They refer to `format_settings`.
static RequestedTypeCastSettings getCastSettingsOfReader(
    const String & format_name, const FormatSettings & format_settings, bool match_names_in_any_case)
{
    const bool check_range = format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Saturate;
    return {
        .null_as_default = format_settings.null_as_default,
        .case_insensitive = match_names_in_any_case,
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
        .check_date_range = check_range,
        .clamp_date_to_midnight = !check_range,
        .check_timestamp_range = check_range && Poco::toLower(format_name) == "orc",
        .format_settings = &format_settings};
}

/// Gives the columns the names and types of `output_header`. The types are converted by the rules of the format reader.
class ConvertToRequestedColumnsTransform final : public ISimpleTransform
{
public:
    ConvertToRequestedColumnsTransform(
        SharedHeader input_header,
        SharedHeader output_header,
        const String & format_name,
        const FormatSettings & format_settings_,
        bool match_names_in_any_case)
        : ISimpleTransform(std::move(input_header), std::move(output_header), false)
        , format_settings(format_settings_)
        , cast_settings(getCastSettingsOfReader(format_name, format_settings, match_names_in_any_case))
    {
    }

    String getName() const override { return "ConvertToRequestedColumnsTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto & from = getInputPort().getHeader();
        const auto & to = getOutputPort().getHeader();
        const size_t num_rows = chunk.getNumRows();
        auto columns = chunk.detachColumns();
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto & requested_type = to.getByPosition(i).type;
            ColumnWithTypeAndName column{columns[i]->convertToFullColumnIfConst(), from.getByPosition(i).type, from.getByPosition(i).name};
            if (column.type->equals(*requested_type))
                continue;
            castColumnToRequestedType(column, requested_type, cast_settings);
            columns[i] = std::move(column.column);
        }
        chunk.setColumns(std::move(columns), num_rows);
    }

private:
    const FormatSettings format_settings;
    const RequestedTypeCastSettings cast_settings;
};

static ActionsDAG substituteIdentityPartitionColumns(
    const ActionsDAG & dag,
    const std::vector<Iceberg::IdentityPartitionColumn> & identity_partition_columns,
    const DataTypes & lake_types,
    const RequestedTypeCastSettings & cast_settings)
{
    const auto required = dag.getRequiredColumns();
    auto find_required = [&](const String & name) -> const DataTypePtr *
    {
        auto it = std::ranges::find_if(required, [&](const auto & column) { return column.name == name; });
        return it == required.end() ? nullptr : &it->type;
    };

    ActionsDAG substitution;
    std::unordered_set<String> read_columns;
    for (const auto & [column_name, sites] : collectIdentitySubstitutions(identity_partition_columns, lake_types, find_required))
    {
        const DataTypePtr & type = *find_required(String(column_name));

        /// A whole-column site stays a bare constant: the file need not store that column.
        const bool reads_column = std::ranges::any_of(sites, [](const auto & site) { return !site.path->empty(); });
        const ActionsDAG::Node * node = reads_column
            ? &substitution.addInput(String(column_name), type)
            : &addIdentityPartitionConstant(substitution, String(column_name), sites.front(), type, cast_settings);

        if (reads_column)
        {
            read_columns.emplace(column_name);
            for (const auto & site : sites)
                node = &addIdentityElementReplacement(substitution, *node, *site.path, site, cast_settings);
        }
        substitution.getOutputs().push_back(&substitution.materializeNode(*node));
    }

    auto result = ActionsDAG::merge(std::move(substitution), dag.clone());

    /// A read column passed through stays the input: the reader does not read a column the filter outputs.
    for (size_t i = 0; i < dag.getOutputs().size(); ++i)
    {
        const auto * output = dag.getOutputs()[i];
        if (output->type != ActionsDAG::ActionType::INPUT || !read_columns.contains(output->result_name))
            continue;
        const auto & inputs = result.getInputs();
        auto input = std::ranges::find_if(inputs, [&](const auto * node) { return node->result_name == output->result_name; });
        if (input != inputs.end())
            result.getOutputs()[i] = *input;
    }
    result.removeUnusedActions(false);
    return result;
}

/// Returns `filter` rewritten to read the columns `schema_transform` reads (the data file's own), or nullptr
/// if the filter reads a subcolumn of a column that the transform changes beyond a rename. An indexHint reading
/// a renamed or changed column is replaced by 1.
static std::shared_ptr<const ActionsDAG> getFilterOverFileColumns(const ActionsDAG & filter, const ActionsDAG & schema_transform)
{
    std::unordered_map<std::string_view, const ActionsDAG::Node *> current_columns;
    for (const auto * output : schema_transform.getOutputs())
        current_columns.emplace(output->result_name, output);

    auto file_column = [](const ActionsDAG::Node * output) -> const ActionsDAG::Node *
    {
        const auto * node = output;
        while (node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.front();
        if (node->type == ActionsDAG::ActionType::INPUT && node->result_type->equals(*output->result_type))
            return node;
        return nullptr;
    };

    /// The current column `name` is, or the one it is a subcolumn of, and the subcolumn suffix (".null", ".x").
    auto find_column = [&](std::string_view name) -> std::pair<const ActionsDAG::Node *, std::string_view>
    {
        if (auto it = current_columns.find(name); it != current_columns.end())
            return {it->second, {}};
        for (size_t pos = name.rfind('.'); pos != std::string_view::npos && pos > 0; pos = name.rfind('.', pos - 1))
            if (auto it = current_columns.find(name.substr(0, pos)); it != current_columns.end())
                return {it->second, name.substr(pos)};
        return {nullptr, {}};
    };

    ActionsDAG::NodeRawConstPtrs needed;
    std::vector<std::tuple<String, DataTypePtr, String>> renamed_subcolumns;
    for (const auto * input : filter.getInputs())
    {
        auto [column, subcolumn] = find_column(input->result_name);
        if (!column)
            continue;
        if (subcolumn.empty())
        {
            needed.push_back(column);
            continue;
        }
        const auto * source = file_column(column);
        if (!source)
            return nullptr;
        if (source->result_name != column->result_name)
            renamed_subcolumns.emplace_back(source->result_name + String(subcolumn), input->result_type, input->result_name);
    }

    auto reads_changed_column = [&](this const auto & self, const ActionsDAG & actions) -> bool
    {
        for (const auto * input : actions.getInputs())
        {
            const auto * column = find_column(input->result_name).first;
            if (!column)
                continue;
            const auto * source = file_column(column);
            if (!source || source->result_name != column->result_name)
                return true;
        }
        for (const auto & node : actions.getNodes())
            if (node.type == ActionsDAG::ActionType::FUNCTION)
                if (const auto * index_hint = FunctionIndexHint::tryGet(node.function_base); index_hint && self(index_hint->getActions()))
                    return true;
        return false;
    };

    auto filter_copy = filter.clone();
    std::unordered_map<const ActionsDAG::Node *, ColumnWithTypeAndName> hints_over_changed_columns;
    for (const auto & node : filter_copy.getNodes())
        if (node.type == ActionsDAG::ActionType::FUNCTION)
            if (const auto * index_hint = FunctionIndexHint::tryGet(node.function_base); index_hint && reads_changed_column(index_hint->getActions()))
                hints_over_changed_columns.emplace(
                    &node,
                    ColumnWithTypeAndName{DataTypeUInt8().createColumnConst(1, 1u), make_intrusive<DataTypeUInt8>(), node.result_name});
    filter_copy.substitute(hints_over_changed_columns);

    auto file_to_current = ActionsDAG::cloneSubDAG(needed, /*remove_aliases=*/ false);
    for (const auto & [file_name, type, current_name] : renamed_subcolumns)
    {
        const auto & file_input = file_to_current.addInput(file_name, type);
        file_to_current.getOutputs().push_back(&file_to_current.addAlias(file_input, current_name));
    }

    const size_t num_filter_outputs = filter.getOutputs().size();
    auto composed = ActionsDAG::merge(std::move(file_to_current), std::move(filter_copy));
    ActionsDAG::NodeRawConstPtrs outputs(composed.getOutputs().begin(), composed.getOutputs().begin() + num_filter_outputs);
    return std::make_shared<const ActionsDAG>(ActionsDAG::cloneSubDAG(outputs, /*remove_aliases=*/ true));
}

/// The bytes per row of the constant columns that `dag` materializes, e.g. the `initial-default` of a field that a
/// data file written under an older schema does not have, including the fields added to a struct. The reader of the
/// file does not form these columns, but every chunk that it returns gets them.
static size_t bytesPerRowOfMaterializedConstants(const ActionsDAG & dag)
{
    size_t bytes = 0;
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
            continue;
        if (const auto * evolution = dynamic_cast<const Iceberg::EvolutionFunctionStruct *>(node.function_base.get()))
            bytes += evolution->getBytesPerRowOfAddedFields();
    }
    for (const auto * node : dag.getOutputs())
    {
        bool materialized = false;
        while (node->children.size() == 1
               && (node->type == ActionsDAG::ActionType::ALIAS
                   || (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "materialize")))
        {
            materialized = materialized || node->type == ActionsDAG::ActionType::FUNCTION;
            node = node->children.front();
        }
        if (!materialized || node->type != ActionsDAG::ActionType::COLUMN || !node->column)
            continue;
        if (const auto * constant = typeid_cast<const ColumnConst *>(node->column.get()))
            bytes += constant->getDataColumn().byteSize();
    }
    return bytes;
}

static std::optional<ActionsDAG> buildIdentityPartitionColumnsDag(
    const Block & header,
    const std::vector<Iceberg::IdentityPartitionColumn> & identity_partition_columns,
    const DataTypes & lake_types,
    const RequestedTypeCastSettings & cast_settings)
{
    auto find_in_header = [&](const String & name) -> const DataTypePtr *
    { return header.has(name) ? &header.getByName(name).type : nullptr; };

    const auto by_column = collectIdentitySubstitutions(identity_partition_columns, lake_types, find_in_header);
    if (by_column.empty())
        return {};

    ActionsDAG dag;
    auto & outputs = dag.getOutputs();
    for (const auto & column : header)
    {
        const ActionsDAG::Node * node = &dag.addInput(column.name, column.type);
        auto it = by_column.find(column.name);
        if (it == by_column.end())
        {
            outputs.push_back(node);
            continue;
        }

        for (const auto & site : it->second)
            node = &addIdentityElementReplacement(dag, *node, *site.path, site, cast_settings);
        outputs.push_back(&dag.materializeNode(*node));
    }
    return dag;
}

StorageObjectStorageSource::StorageObjectStorageSource(
    const StorageID & storage_id_,
    String name_,
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    StorageSnapshotPtr storage_snapshot_,
    const ReadFromFormatInfo & info,
    const std::optional<FormatSettings> & format_settings_,
    ContextPtr context_,
    UInt64 max_block_size_,
    std::shared_ptr<IObjectIterator> file_iterator_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_,
    bool need_only_count_,
    bool count_in_one_chunk_,
    LazyObjectStorageFileRegistryPtr lazy_row_index_registry_,
    ObjectStorageTopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key_,
    std::shared_ptr<ThreadPool> shared_create_reader_pool_,
    ReadersAheadPtr readers_ahead_,
    RowsToReadTotalPtr rows_to_read_total_)
    : ISource(std::make_shared<const Block>(info.source_header), false)
    , storage_id(storage_id_)
    , name(std::move(name_))
    , object_storage(object_storage_)
    , configuration(configuration_)
    , storage_snapshot(std::move(storage_snapshot_))
    , read_context(context_)
    , format_settings(format_settings_)
    , max_block_size(max_block_size_)
    , need_only_count(need_only_count_)
    , count_in_one_chunk(count_in_one_chunk_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
    , top_k_query_condition_cache_key(std::move(top_k_query_condition_cache_key_))
    , read_from_format_info(info)
    , create_reader_pool(
          shared_create_reader_pool_
              ? shared_create_reader_pool_
              : std::make_shared<ThreadPool>(
                  CurrentMetrics::StorageObjectStorageThreads,
                  CurrentMetrics::StorageObjectStorageThreadsActive,
                  CurrentMetrics::StorageObjectStorageThreadsScheduled,
                  1 /* max_threads */))
    , owns_create_reader_pool(shared_create_reader_pool_ == nullptr)
    , file_iterator(file_iterator_)
    , schema_cache(StorageObjectStorage::getSchemaCache(context_, configuration->getTypeName()))
    , create_reader_scheduler(threadPoolCallbackRunnerUnsafe<ReaderHolder>(*create_reader_pool, ThreadName::READER_POOL))
    , readers_ahead(readers_ahead_ ? std::move(readers_ahead_) : std::make_shared<ReadersAhead>())
    , rows_to_read_total(std::move(rows_to_read_total_))
    , rows_to_read_counter(*this, rows_to_read_total)
    , lazy_row_index_registry(std::move(lazy_row_index_registry_))
{
    if (format_filter_info && format_filter_info->condition_hash)
        query_condition_cache_table_id = getQueryConditionCacheTableId(
            storage_id, *configuration, storage_snapshot, *format_filter_info, format_settings);
}

UUID StorageObjectStorageSource::getQueryConditionCacheTableId(
    const StorageID & storage_id,
    const StorageObjectStorageConfiguration & configuration,
    const StorageSnapshotPtr & storage_snapshot,
    const FormatFilterInfo & format_filter_info,
    const std::optional<FormatSettings> & format_settings)
{
    return QueryConditionCache::getTableIdForFileEntries(
        storage_id.uuid,
        configuration.format,
        configuration.compression_method,
        storage_snapshot->metadata->getColumns(),
        format_filter_info.column_mapper.get(),
        format_settings ? &*format_settings : nullptr);
}

StorageObjectStorageSource::~StorageObjectStorageSource()
{
    LOG_DEBUG(log, "Source finished: files_read={}", total_files_read);
    /// An in-flight reader task captures `this`, so it must not outlive the source. A shared pool
    /// also serves other sources, so wait on this source's own tasks instead: the ones whose readers
    /// nobody took. A source that took a reader has waited for it.
    if (owns_create_reader_pool)
        create_reader_pool->wait();
    removeReadersCreatedAhead();
    stopReading();

    try
    {
        writePendingTopKQueryConditionCacheEntries();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to write to query condition cache");
    }
}

void StorageObjectStorageSource::writePendingTopKQueryConditionCacheEntries()
{
    if (pending_top_k_query_condition_cache_entries.empty())
        return;

    auto query_condition_cache = Context::getGlobalContextInstance()->getQueryConditionCache();
    if (!query_condition_cache)
        return;

    /// The threshold only ever tightens towards the final one, whatever state the query is in:
    /// a row group whose rows all sort strictly beyond it holds no row of the result - `__topKFilter`
    /// keeps rows equal to the threshold, as they may still tie-break into the result.
    const auto & tracker = *format_filter_info->top_k_filter->threshold_tracker;
    for (const auto & entry : pending_top_k_query_condition_cache_entries)
    {
        std::unordered_set<size_t> matched_row_groups(entry.matched_row_groups.begin(), entry.matched_row_groups.end());
        if (tracker.isSet())
            for (const auto & [row_group, best_value] : entry.best_values)
                if (!tracker.isValueInsideThreshold(best_value))
                    matched_row_groups.erase(row_group);

        const MarkRanges unmatched_ranges = unmatchedRowGroupRanges(matched_row_groups, entry.total_row_groups);
        if (unmatched_ranges.empty())
            continue;

        query_condition_cache->write(
            storage_id.uuid,
            entry.cache_file_key,
            *top_k_query_condition_cache_key->condition_hash,
            top_k_query_condition_cache_key->condition,
            unmatched_ranges,
            entry.total_row_groups,
            /*has_final_mark=*/false);
    }
}

ObjectIteratorListingAllForTopKQueryConditionCache::ObjectIteratorListingAllForTopKQueryConditionCache(
    ObjectIterator iterator_, std::shared_ptr<ObjectStorageTopKQueryConditionCacheKey> key_, std::shared_ptr<QueryStatus> query_status_)
    : iterator(std::move(iterator_))
    , key(std::move(key_))
    , query_status(std::move(query_status_))
{
}

ObjectInfoPtr ObjectIteratorListingAllForTopKQueryConditionCache::next(size_t processor)
{
    /// The inner iterator has advanced past the objects listed before a failure, so listing cannot
    /// be retried: every caller gets the exception.
    std::call_once(listed, [&]
    {
        try
        {
            listObjects(processor);
        }
        catch (...)
        {
            listing_exception = std::current_exception();
        }
    });
    if (listing_exception)
        std::rethrow_exception(listing_exception);

    size_t current_index = index.fetch_add(1);
    if (current_index < objects.size())
        return objects[current_index];
    if (listed_all)
        return nullptr;
    return iterator->next(processor);
}

void ObjectIteratorListingAllForTopKQueryConditionCache::listObjects(size_t processor)
{
    /// One object more than the limit is listed to tell exactly `MAX_OBJECTS` objects from more.
    while (objects.size() <= MAX_OBJECTS)
    {
        /// Listing an object may take a request (e.g. a `HEAD` for each explicit key), so a cancelled
        /// query must not go on listing until all objects are collected. When the time limit is
        /// exceeded with `timeout_overflow_mode = 'break'`, the rest comes from `iterator` without a key.
        if (query_status && !query_status->checkTimeLimit())
            return;

        auto object = iterator->next(processor);
        if (!object || object->getPath().empty())
        {
            listed_all = true;
            break;
        }
        objects.push_back(std::move(object));
    }

    if (!listed_all)
        return;

    /// The cache entries of a file are keyed by its path and ETag (`makeQueryConditionCacheKey`), and the
    /// TopK key covers these keys of all files, in any order. An object without a usable ETag (or one
    /// inside an archive, or a part of an object) makes no key.
    std::vector<String> file_keys;
    file_keys.reserve(objects.size());
    for (const auto & object : objects)
    {
        if (object->isArchive() || object->file_bucket_info)
            return;
        auto file_key = StorageObjectStorageSource::makeQueryConditionCacheKey(*object, /*is_data_lake=*/ false);
        if (!file_key)
            return;
        file_keys.push_back(std::move(*file_key));
    }
    std::sort(file_keys.begin(), file_keys.end());

    SipHash files_hash;
    for (const auto & file_key : file_keys)
    {
        files_hash.update(file_key.size());
        files_hash.update(file_key);
    }

    /// `size_t` (not `UInt64`) so `boost::hash_combine` binds on platforms where they differ (e.g. Apple).
    size_t condition_hash = key->condition_hash_without_files;
    boost::hash_combine(condition_hash, files_hash.get64());
    key->condition_hash = condition_hash;
}

std::string StorageObjectStorageSource::getUniqueStoragePathIdentifier(
    const StorageObjectStorageConfiguration & configuration, const ObjectInfo & object_info, bool include_connection_info)
{
    std::string result = formatObjectPath(configuration, object_info.getPath(), include_connection_info);

    /// For web URL shards the same relative path can be produced by different expanded URL options
    /// (e.g. `http://{host1,host2}/data/**`). Including `read_source_index` keeps schema/count cache
    /// identity aligned with the scheduling/read identity, so one shard cannot reuse another shard's
    /// cached schema or row count without reading the correct object.
    ///
    /// This suffix is internal to the cache/task identity and must not leak into user-visible values:
    /// when `include_connection_info` is false the result is also used as the `_path` virtual column
    /// and as the `_path` / `_file` filter values in `GlobIterator`, where the `read_source_index`
    /// suffix would both expose the internal index and break predicates written against the real path.
    if (include_connection_info && object_info.relative_path_with_metadata.read_source_index)
        result += fmt::format("#read_source_index={}", *object_info.relative_path_with_metadata.read_source_index);

#if USE_AWS_S3
    /// A URL with `versionId` reads that version of each object.
    if (include_connection_info)
    {
        if (const auto * s3_configuration = dynamic_cast<const StorageS3Configuration *>(&configuration);
            s3_configuration && !s3_configuration->url.version_id.empty())
            result += fmt::format("#versionId={}", s3_configuration->url.version_id);
    }
#endif
#if USE_AZURE_BLOB_STORAGE
    /// The same for the `version_id` argument of `azureBlobStorage`.
    if (include_connection_info)
    {
        if (const auto * azure_configuration = dynamic_cast<const StorageAzureConfiguration *>(&configuration);
            azure_configuration && !azure_configuration->getBlobVersionId().empty())
            result += fmt::format("#versionId={}", azure_configuration->getBlobVersionId());
    }
#endif

    if (include_connection_info)
        result = getArchiveEntryKey(result, object_info.archive_entry_index);

    return result;
}

std::optional<ObjectMetadata> StorageObjectStorageSource::tryMakeObjectMetadataFromTableRecords(
    const StorageObjectStorageConfiguration & configuration, const ObjectInfo & object_info, const StorageID & storage_id)
{
    return tryMakeObjectMetadataFromTableRecords(
        configuration, storage_id, object_info.getFileSizeHint(), object_info.getFileFormat().value_or(configuration.format));
}

std::optional<ObjectMetadata> StorageObjectStorageSource::tryMakeObjectMetadataFromTableRecords(
    const StorageObjectStorageConfiguration & configuration, const StorageID & storage_id,
    std::optional<size_t> size_from_table, const String & file_format)
{
    /// Parquet and ORC locate their footer from the size, so a wrong size fails the read instead of dropping rows.
    if (!configuration.dataFilesAreImmutable()
        || storage_id.uuid == UUIDHelpers::Nil
        || !size_from_table
        || !(boost::iequals(file_format, "Parquet") || boost::iequals(file_format, "ORC")))
        return std::nullopt;

    return ObjectMetadata::fromTableRecords(
        size_from_table,
        fmt::format("immutable:{}:{}:{}:{}", toString(storage_id.uuid), storage_id.database_name,
                    configuration.getDataSourceDescription(), *size_from_table));
}

static void letPositionDeletesUseTableRecords(
    ObjectInfo & object_info, const StorageObjectStorageConfigurationPtr & configuration, const StorageID & storage_id)
{
#if USE_AVRO
    auto * iceberg_object = dynamic_cast<IcebergDataObjectInfo *>(&object_info);
    if (!iceberg_object || iceberg_object->info.position_deletes_objects.empty())
        return;

    iceberg_object->position_delete_metadata_from_table = [configuration, storage_id](const Iceberg::PositionDeleteObject & position_delete)
    {
        std::optional<size_t> size_from_table;
        if (position_delete.file_size_in_bytes > 0)
            size_from_table = static_cast<size_t>(position_delete.file_size_in_bytes);
        return StorageObjectStorageSource::tryMakeObjectMetadataFromTableRecords(
            *configuration, storage_id, size_from_table, position_delete.file_format);
    };
#else
    UNUSED(object_info);
    UNUSED(configuration);
    UNUSED(storage_id);
#endif
}

/// The object identifier already uses the full path, so files that share a base name in
/// different directories do not collide. For general (non-data-lake) remote objects the path
/// alone is not a stable identity - an object can be overwritten in place under the same path -
/// so the ETag is folded in as a content-version token; a query after an overwrite then misses
/// rather than reusing stale row-group information. This only holds when the ETag is a strong
/// content identifier: a weak token (e.g. HDFS's second-precision `(mtime, size)`) can stay the
/// same across a same-second, same-size overwrite and would let the cache serve stale row-group
/// skip marks (missing rows). We therefore skip the cache unless `isEtagUsableAsCacheKey` holds,
/// matching the filesystem/page/Parquet-metadata cache checks (fail-close). Data-lake data files
/// are immutable, so the path is a stable identity on its own and no ETag is required (this also
/// avoids disabling the cache for data lakes whose object metadata does not carry an ETag).
/// The path is relative to the storage, which the table UUID identifies. Without a table UUID the
/// entries of all such tables with the same format, compression and structure share one namespace
/// (see `QueryConditionCache::getTableIdForFileEntries`), so the path is qualified by the storage it
/// is in (endpoint, bucket, container, ...) instead. The
/// connection info can carry secrets (a signed URL, userinfo in an HDFS URI), and so can the path itself
/// (a web index can link to `data.parquet?token=...`), while the `part_name` is visible in
/// `system.query_condition_cache` and in the logs. So the key is the path without its query and fragment,
/// for readability only, followed by a hash of the complete identifier and the qualified path. The hash
/// has a fixed length at the end, so the key stays unambiguous.
std::optional<String> StorageObjectStorageSource::makeQueryConditionCacheKey(
    const StorageObjectStorageConfiguration & configuration, const ObjectInfo & object_info, const UUID & table_uuid)
{
    String identifier = object_info.getIdentifier(/*include_file_bucket_info=*/false);
    if (table_uuid == UUIDHelpers::Nil)
    {
        const String qualified_path = getUniqueStoragePathIdentifier(configuration, object_info, /*include_connection_info=*/true);
        /// NUL cannot occur in a path, so it separates the two unambiguously.
        const String hashed = sipHash128String(identifier + '\0' + qualified_path);
        identifier = String(stripQueryAndFragment(identifier)) + "#storage=" + hashed;
    }
    return makeQueryConditionCacheKey(identifier, object_info, configuration.isDataLakeConfiguration());
}

std::optional<String> StorageObjectStorageSource::makeQueryConditionCacheKey(const ObjectInfo & object_info, bool is_data_lake)
{
    return makeQueryConditionCacheKey(object_info.getIdentifier(/*include_file_bucket_info=*/false), object_info, is_data_lake);
}

std::optional<String> StorageObjectStorageSource::makeQueryConditionCacheKey(
    const String & identifier, const ObjectInfo & object_info, bool is_data_lake)
{
    if (is_data_lake)
        return identifier;
    const auto & metadata = object_info.getObjectMetadata();
    if (!metadata || !metadata->isEtagUsableAsCacheKey())
        return std::nullopt;
    return QueryConditionCache::makeFilePartName(identifier, metadata->etag);
}

StorageMetadataPtr StorageObjectStorageSource::ensureDataLakeTableState(
    const StorageObjectStorageConfiguration & configuration, StorageMetadataPtr storage_metadata, const ContextPtr & local_context)
{
    /// The state is normally set by `updateExternalDynamicMetadataIfExists` during query analysis,
    /// but it can be missing due to race conditions between concurrent queries (TOCTOU between
    /// `setInMemoryMetadata` and `getInMemoryMetadataPtr`), or when called from code paths that bypass
    /// the analyzer/interpreter (e.g. schema inference, cluster functions with nullptr metadata).
    if (!configuration.isDataLakeConfiguration()
        || (storage_metadata && storage_metadata->datalake_table_state.has_value()))
        return storage_metadata;

    auto state = configuration.getTableStateSnapshot(local_context);
    if (!state)
        return storage_metadata;

    auto fixed_metadata = storage_metadata
        ? std::make_shared<StorageInMemoryMetadata>(*storage_metadata)
        : std::make_shared<StorageInMemoryMetadata>();
    fixed_metadata->setDataLakeTableState(*state);
    return fixed_metadata;
}

std::shared_ptr<IObjectIterator> StorageObjectStorageSource::createFileIterator(
    StorageObjectStorageConfigurationPtr configuration,
    const StorageObjectStorageQuerySettings & query_settings,
    ObjectStoragePtr object_storage,
    StorageMetadataPtr storage_metadata,
    bool distributed_processing,
    const ContextPtr & local_context,
    const ActionsDAG::Node * predicate,
    const ActionsDAG * filter_actions_dag,
    const NamesAndTypesList & virtual_columns,
    const NamesAndTypesList & hive_columns,
    ObjectInfos * read_keys,
    std::function<void(FileProgress)> file_progress_callback,
    bool ignore_archive_globs,
    bool skip_object_metadata,
    bool with_tags,
    const std::optional<FormatSettings> & format_settings)
{
    const bool is_archive = configuration->isArchive();
    const bool match_web_paths_only = configuration->getType() == ObjectStorageType::Web;

    if (distributed_processing)
    {
        const bool expect_whole_archive = !local_context->getSettingsRef()[Setting::cluster_function_process_archive_on_multiple_nodes];

        auto distributed_iterator = std::make_unique<ReadTaskIterator>(
            local_context->getClusterFunctionReadTaskCallback(),
            local_context->getSettingsRef()[Setting::max_threads],
            /*is_archive_=*/is_archive && !expect_whole_archive,
            object_storage,
            local_context,
            inputFormatDoesNotReadFile(configuration->format));

        if (is_archive && expect_whole_archive)
        {
            return std::make_shared<ArchiveIterator>(
                object_storage,
                configuration,
                std::move(distributed_iterator),
                local_context,
                /* read_keys */nullptr);
        }

        return distributed_iterator;
    }

    std::unique_ptr<IObjectIterator> iterator;
    const auto & reading_path = configuration->getPathForRead();
    /// An archive exposes `_path` and `_file` values for its entries, while this iterator usually
    /// sees only the outer archive object. A known, non-glob archive member is an exception: its
    /// virtual path is known before opening the archive, so filter it before probing a missing outer
    /// archive. This only works when the outer archive paths are materialized locally - explicit keys
    /// or a single brace expansion - so that the member name can be appended to each concrete path.
    /// The outer path must not contain a general glob: that form goes through `GlobIterator`, which
    /// builds filter values from the listed outer archive objects, not from the entry virtual paths,
    /// so pushing an entry-level predicate there would wrongly discard every archive. Such archive
    /// forms still need the regular filter step after `ArchiveIterator` has created entry object infos.
    const bool is_explicit_archive_member = is_archive && !configuration->isPathInArchiveWithGlobs()
        && (!reading_path.hasGlobs() || (!match_web_paths_only && hasExactlyOneBracketsExpansion(reading_path.path)));
    const auto * path_filter_predicate = is_archive && !is_explicit_archive_member ? nullptr : predicate;
    /// `KeysIterator` carries only path strings and drops `read_source_index`. For web URL shards the
    /// same relative path can come from different expanded URL options (e.g. `http://{h1,h2}/data/**`),
    /// so losing the source index would make `WebObjectStorage::readObject` treat all shards as failover
    /// for that path and silently miss rows. Always use `GlobIterator` for web listings, which preserves
    /// the source index.
    if (!match_web_paths_only && reading_path.hasGlobs() && hasExactlyOneBracketsExpansion(reading_path.path))
    {
        auto paths = expandSelectionGlob(reading_path.path);
        ExpressionActionsPtr deferred_filter_actions;
        std::vector<String> archive_member_names;

        if (auto filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(path_filter_predicate, virtual_columns, local_context, hive_columns))
        {
            Strings filter_paths;
            filter_paths.reserve(paths.size());
            for (const auto & path : paths)
                filter_paths.push_back(joinPathUnderPrefix(configuration->getNamespace(), path));

            if (is_explicit_archive_member)
            {
                for (auto & path : filter_paths)
                    path += fmt::format("::{}", configuration->getPathInArchive());
                archive_member_names.assign(paths.size(), configuration->getPathInArchive());
            }

            if (VirtualColumnUtils::buildSetsForDAG(*filter_dag, local_context))
            {
                auto actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(local_context));
                VirtualColumnUtils::filterSourcesByIndexes(
                    paths,
                    VirtualColumnUtils::getFilterByPathAndFileIndexes(
                        filter_paths, actions, virtual_columns, hive_columns, local_context,
                        format_settings,
                        is_explicit_archive_member ? &archive_member_names : nullptr));
            }
            else
            {
                deferred_filter_actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(local_context));
            }
        }

        iterator = std::make_unique<KeysIterator>(
            paths, object_storage, virtual_columns, is_archive ? nullptr : read_keys,
            query_settings.ignore_non_existent_file, skip_object_metadata, with_tags,
            file_progress_callback, deferred_filter_actions, hive_columns, configuration->getNamespace(), local_context,
            is_explicit_archive_member ? configuration->getPathInArchive() : String{}, format_settings);
    }
    else if (reading_path.hasGlobs())
    {
        // Try extract _path values from filter, which will allow to use KeysIterator instead of GlobIterator.
        /// Not for archives: their `_path` values are entry virtual paths (`<archive>::<member>`), which
        /// are not object keys - they can neither be validated against the outer glob nor listed by
        /// `KeysIterator`, so the extraction would drop every archive (or probe a bogus key when the
        /// outer glob happens to match the full entry string). Archives keep `GlobIterator`, and the
        /// entry-level predicate is applied after `ArchiveIterator` has created entry object infos.
        std::optional<Strings> paths;

        /// Not for a storage with real directories under a path that makes it walk the whole tree (see `GlobIterator`):
        /// that walk does not go through the symbolic links to directories, while a key can name a file behind
        /// such a link. The filter must not find a file that the listing does not give, so the listing decides.
        const bool listing_passes_over_directory_links = object_storage->supportsIterationWithDirectoryFilter()
            && (globPathHasRecursiveWildcard(reading_path.path) || globSelectorSpansPathComponents(reading_path.path));

        /// Not when a data column named `_path` shadows the virtual one.
        if (!match_web_paths_only && !is_archive && !listing_passes_over_directory_links
            && filter_actions_dag && virtual_columns.contains("_path")
            && local_context->getSettingsRef()[Setting::s3_path_filter_limit])
            paths = VirtualColumnUtils::extractPathValuesFromFilter(
                filter_actions_dag, local_context, local_context->getSettingsRef()[Setting::s3_path_filter_limit]);

        /// Validate that extracted paths match the glob pattern to prevent scanning unallowed data.
        /// The extracted values are `_path` column values, so they need that column's formatter
        /// inverted rather than a plain relative(). That inverse is not unique: under a non-empty
        /// namespace a key that keeps a leading separator renders exactly like the same key without
        /// it. When the glob accepts both spellings of a value there is no way to tell which object
        /// was meant, and guessing would read the wrong one, so the extraction is given up on and
        /// the listing decides - `GlobIterator` matches the keys as they really are.
        std::optional<Strings> validated_paths;
        if (paths)
        {
            re2::RE2 matcher(makeRegexpPatternFromGlobs(reading_path.path));
            if (!matcher.ok())
                throw Exception(
                    ErrorCodes::CANNOT_COMPILE_REGEXP, "Cannot compile regex from glob ({}): {}", reading_path.path, matcher.error());

            validated_paths.emplace();
            for (const auto & path : paths.value())
            {
                std::optional<String> matched_key;
                for (auto & candidate : candidateKeysUnderPrefix(configuration->getNamespace(), path))
                {
                    const auto & path_for_matching = match_web_paths_only ? getPathComponentForGlobMatching(candidate) : candidate;
                    if (!RE2::FullMatch(path_for_matching, matcher))
                        continue;

                    /// The match is a match of text: `/data/*/file` matches `/data/../file`. A storage that is
                    /// a file system would read `/file` for this key, which is outside of the glob, and which
                    /// no listing gives, so it must not be read. In an object storage it can be the name of
                    /// an object, which a listing finds. The listing is right in both cases, so it decides.
                    if (keyHasDotOrEmptySegmentUnderGlob(path_for_matching, reading_path.path))
                    {
                        matched_key.reset();
                        validated_paths.reset();
                        break;
                    }

                    if (matched_key)
                    {
                        matched_key.reset();
                        validated_paths.reset();
                        break;
                    }
                    matched_key = std::move(candidate);
                }

                if (!validated_paths)
                    break;
                if (matched_key)
                    validated_paths->push_back(std::move(*matched_key));
            }

            /// The validated keys stand in for the glob listing, so they must obey the same visibility rule:
            /// otherwise a `WHERE _path = ...` predicate would read hidden objects that the table scan skips,
            /// and the result would depend on `s3_path_filter_limit`.
            if (validated_paths && shouldSkipHiddenFiles(query_settings, *configuration))
            {
                const size_t hidden_check_offset = getHiddenCheckOffset(reading_path.path);
                std::erase_if(
                    *validated_paths,
                    [&](const String & key) { return pathHasHiddenSegment(key, hidden_check_offset); });
            }
        }

        // If there are no validated paths, use the glob iterator to scan all matching files.
        // Otherwise use the key-based iterator (even if the list is empty, indicating no scanning
        // is required).
        if (!validated_paths)
            iterator = std::make_unique<GlobIterator>(
                object_storage,
                configuration,
                path_filter_predicate,
                virtual_columns,
                hive_columns,
                local_context,
                is_archive ? nullptr : read_keys,
                query_settings.list_object_keys_size,
                query_settings.list_object_parallelism,
                query_settings.throw_on_zero_files_match,
                shouldSkipHiddenFiles(query_settings, *configuration),
                with_tags,
                file_progress_callback,
                format_settings);
        else
        {
            /// The validated keys stand in for a listing: a listing never yields a key that does not exist,
            /// so a candidate that names no object must be skipped, not probed with an exception. Otherwise
            /// `WHERE _path = '<something that matches the glob but is not there>'` would throw where the
            /// glob alone returns no rows, and a mixed `IN` would throw instead of returning the existing part.
            /// The metadata is fetched here for the same reason even when the caller would defer it (cluster
            /// mode): the probe is what tells a missing candidate apart, and a listing would have carried the
            /// metadata anyway.
            iterator = std::make_unique<KeysIterator>(
                *validated_paths,
                object_storage,
                virtual_columns,
                is_archive ? nullptr : read_keys,
                /*ignore_non_existent_files=*/true,
                /*skip_object_metadata=*/false,
                with_tags,
                file_progress_callback);
        }
    }
    else if (configuration->supportsFileIterator())
    {
        storage_metadata = ensureDataLakeTableState(*configuration, std::move(storage_metadata), local_context);

        auto iter = configuration->iterate(
            filter_actions_dag,
            filter_actions_dag ? std::function<void(FileProgress)>{} : file_progress_callback,
            query_settings.list_object_keys_size, storage_metadata, local_context);

        if (filter_actions_dag)
        {
            iter = std::make_shared<ObjectIteratorWithPathAndFileFilter>(
                std::move(iter),
                *filter_actions_dag,
                virtual_columns,
                hive_columns,
                configuration,
                local_context,
                file_progress_callback);
        }
        return iter;
    }
    else
    {
        Strings keys;
        Strings paths;
        ExpressionActionsPtr deferred_filter_actions;

        auto filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(path_filter_predicate, virtual_columns, local_context, hive_columns);
        if (filter_dag)
        {
            const auto configuration_paths = configuration->getPaths();

            keys.reserve(configuration_paths.size());

            for (const auto & path: configuration_paths)
            {
                keys.emplace_back(path.path);
            }

            paths.reserve(keys.size());
            for (const auto & key : keys)
                paths.push_back(formatObjectPath(*configuration, key, /*include_connection_info=*/false));

            if (is_explicit_archive_member)
            {
                for (auto & path : paths)
                    path += fmt::format("::{}", configuration->getPathInArchive());
            }

            std::vector<String> archive_member_names;
            if (is_explicit_archive_member)
                archive_member_names.assign(keys.size(), configuration->getPathInArchive());

            /// Unlike `GlobIterator`, which applies its filter while listing objects (that is, when the
            /// pipeline runs), the keys are pruned here, while the pipeline is being built. A set can
            /// still be unbuilt at this point: `ReadFromObjectStorageStep::applyFilters` leaves the sets
            /// of `globalIn` / `globalNotIn` alone so that `ReadFromRemote` can attach an external table
            /// to them first, and plan optimization has since moved the subquery plan of such a set into
            /// `CreatingSetsStep`, so `buildSetsForDAG` cannot build it here either - it only becomes
            /// ready when the pipeline runs. Executing a not-ready set here throws "Not-ready Set is
            /// passed as the second argument", so defer the filter to `KeysIterator::next` instead: it
            /// runs when the pipeline runs, after `CreatingSetsStep` has built the set. The filter must
            /// still be applied before the metadata probe in `next` (not merely left to the `Filter`
            /// step above this source), because probing a filtered-out nonexistent key would throw
            /// FILE_DOESNT_EXIST.
            if (VirtualColumnUtils::buildSetsForDAG(*filter_dag, local_context))
            {
                auto actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(local_context));
                VirtualColumnUtils::filterSourcesByIndexes(
                    keys,
                    VirtualColumnUtils::getFilterByPathAndFileIndexes(
                        paths, actions, virtual_columns, hive_columns, local_context,
                        format_settings,
                        is_explicit_archive_member ? &archive_member_names : nullptr));
            }
            else
            {
                deferred_filter_actions = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(local_context));
            }
        }
        else
        {
            const auto configuration_paths = configuration->getPaths();
            keys.reserve(configuration_paths.size());
            for (const auto & path: configuration_paths)
            {
                keys.emplace_back(path.path);
            }
        }

        iterator = std::make_unique<KeysIterator>(
            keys, object_storage, virtual_columns, is_archive ? nullptr : read_keys,
            query_settings.ignore_non_existent_file, /*skip_object_metadata=*/false, with_tags,
            file_progress_callback, deferred_filter_actions, hive_columns, configuration->getNamespace(), local_context,
            is_explicit_archive_member ? configuration->getPathInArchive() : String{}, format_settings);
    }

    if (is_archive)
    {
        return std::make_shared<ArchiveIterator>(
            object_storage, configuration, std::move(iterator), local_context, read_keys, ignore_archive_globs);
    }

    return iterator;
}

void StorageObjectStorageSource::lazyInitialize()
{
    if (initialized)
        return;

    reader = takeNextReader(/*created_ahead_first=*/ false);
    if (reader)
    {
        startReading();
        ++total_files_read;
        addTotalRowsApproxFromMetadata(*reader.getObjectInfo());
        createReaderAhead();
    }
    initialized = true;
}

void StorageObjectStorageSource::startReading()
{
    if (is_counted_as_reading)
        return;

    std::lock_guard lock(readers_ahead->mutex);
    readers_ahead->sources_reading.fetch_add(1, std::memory_order_relaxed);
    is_counted_as_reading = true;
}

void StorageObjectStorageSource::stopReading()
{
    if (!is_counted_as_reading)
        return;

    std::lock_guard lock(readers_ahead->mutex);
    readers_ahead->sources_reading.fetch_sub(1, std::memory_order_relaxed);
    is_counted_as_reading = false;
}

void StorageObjectStorageSource::createReaderAhead()
{
    /// Called for every chunk, so it is checked without the mutex first.
    if (readers_ahead->no_more_files.load(std::memory_order_relaxed)
        || is_creating_reader_ahead.load(std::memory_order_relaxed)
        || readers_ahead->num_readers.load(std::memory_order_relaxed) >= readers_ahead->sources_reading.load(std::memory_order_relaxed))
        return;

    /// Even if task is finished the thread may be not freed in pool.
    /// So wait until it will be freed before scheduling a new task.
    /// Skipped for a shared pool: that would serialize the other sources using it.
    if (owns_create_reader_pool)
        create_reader_pool->wait();

    std::promise<std::future<ReaderHolder>> scheduled;
    auto scheduled_future = scheduled.get_future();
    {
        std::lock_guard lock(readers_ahead->mutex);
        if (readers_ahead->readers.size() >= readers_ahead->sources_reading.load(std::memory_order_relaxed))
            return;

        /// The place for the reader is made before the task is scheduled: a source that finds no file in
        /// the iterator after the task has taken the last one finds the reader here, and a task whose
        /// reader is not there would not be waited for, see the destructor.
        readers_ahead->readers.push_back(ReadersAhead::Entry{.reader = std::move(scheduled_future), .creator = this});
        readers_ahead->num_readers.store(readers_ahead->readers.size(), std::memory_order_relaxed);
    }

    /// The task is scheduled without the mutex. Scheduling may start a thread, and the sources of a read
    /// get their first readers at the same time: under the mutex they would start to read one after another.
    is_creating_reader_ahead.store(true, std::memory_order_relaxed);
    std::future<ReaderHolder> task;
    try
    {
        task = createReaderAsync();
    }
    catch (...)
    {
        is_creating_reader_ahead.store(false, std::memory_order_relaxed);
        /// The place stays, because another source may have taken it already: that source gets the exception as well.
        scheduled.set_exception(std::current_exception());
        throw;
    }
    /// Nothing may throw between the scheduling and this line: `removeReadersCreatedAhead` takes an exception
    /// in `scheduled` to mean that there is no task to wait for.
    scheduled.set_value(std::move(task));
}

StorageObjectStorageSource::ReaderHolder StorageObjectStorageSource::takeNextReader(bool created_ahead_first)
{
    ReaderHolder result;
    if (created_ahead_first)
        result = takeReaderCreatedAhead();
    if (!result && !readers_ahead->no_more_files.load(std::memory_order_relaxed))
        result = createReader();
    /// The readers created ahead, also the ones created in the meantime, may have taken the last files
    /// of the iterator.
    if (!result)
        result = takeReaderCreatedAhead();
    rows_to_read_counter.nextFile(static_cast<bool>(result));
    return result;
}

StorageObjectStorageSource::ReaderHolder StorageObjectStorageSource::takeReaderCreatedAhead()
{
    /// A cancelled source does not wait for the readers one after another.
    while (!isCancelled())
    {
        std::future<std::future<ReaderHolder>> scheduled;
        {
            std::lock_guard lock(readers_ahead->mutex);
            if (readers_ahead->readers.empty())
                return {};

            scheduled = std::move(readers_ahead->readers.front().reader);
            readers_ahead->readers.pop_front();
            readers_ahead->num_readers.store(readers_ahead->readers.size(), std::memory_order_relaxed);
        }

        /// The first `get` waits until the task is scheduled, the second one until it is finished.
        if (auto result = scheduled.get().get())
            return result;
        /// The iterator had no file for this one, but may have had one for a reader that was created after it.
    }
    return {};
}

void StorageObjectStorageSource::removeReadersCreatedAhead()
{
    while (true)
    {
        std::future<std::future<ReaderHolder>> scheduled;
        {
            std::lock_guard lock(readers_ahead->mutex);
            auto it = std::find_if(
                readers_ahead->readers.begin(), readers_ahead->readers.end(),
                [this](const ReadersAhead::Entry & entry) { return entry.creator == this; });
            if (it == readers_ahead->readers.end())
                return;

            scheduled = std::move(it->reader);
            readers_ahead->readers.erase(it);
            readers_ahead->num_readers.store(readers_ahead->readers.size(), std::memory_order_relaxed);
        }

        std::future<ReaderHolder> task;
        try
        {
            task = scheduled.get();
        }
        catch (...)
        {
            /// Ok: the task was not scheduled, so there is nothing to wait for, and `createReaderAhead` has thrown this exception.
            continue;
        }
        task.wait();
    }
}

void StorageObjectStorageSource::onFinish()
{
    parser_shared_resources->finishStream();
}

void StorageObjectStorageSource::cancel(CancelReason reason) noexcept
{
    if (reason == CancelReason::PartialResult && keep_reading_on_partial_result)
        return;

    ISource::cancel(reason);
}

Chunk StorageObjectStorageSource::generate()
{
    lazyInitialize();

    while (true)
    {
        addScanTotalsFromIterator();
        rows_to_read_counter.reportTotal();

        if (isCancelled() || !reader)
        {
            if (reader)
                reader.cancel();
            break;
        }

        createReaderAhead();

        Chunk chunk;
        const bool has_chunk = reader.pull(chunk);
        rows_to_read_counter.countFile(reader.getApproxTotalRowsToRead());

        if (has_chunk)
        {
            UInt64 num_rows = chunk.getNumRows();
            total_rows_in_file += num_rows;

            size_t chunk_size = 0;
            size_t rows_read = 0;
            if (const auto * input_format = reader.getInputFormat())
            {
                chunk_size = input_format->getApproxBytesReadForChunk();
                rows_read = input_format->getApproxRowsReadForChunk();
            }

            progress(rows_read ? rows_read : num_rows, chunk_size ? chunk_size : chunk.bytes());

            const auto & object_info = reader.getObjectInfo();
            const auto & filename = object_info->getFileName();

            auto object_metadata = object_info->getObjectMetadata();

            chassert(object_metadata);

            const auto path = getUniqueStoragePathIdentifier(*configuration, *object_info, false);

            ColumnPtr materialized_row_ids;
            ColumnPtr materialized_last_updated_sequence_numbers;
            /// Without an input format the chunk comes from the count-from-cache path, which reads no
            /// file and therefore carries no row lineage columns.
            if (const auto lineage_columns = reader.getInputFormat()
                    ? getMaterializedRowLineageColumns(
                          *object_info, read_from_format_info, object_info->getFileFormat().value_or(configuration->format))
                    : Names{};
                !lineage_columns.empty())
            {
                auto columns = chunk.detachColumns();
                chassert(columns.size() >= lineage_columns.size());
                const size_t first_lineage_column = columns.size() - lineage_columns.size();

                for (size_t i = 0; i < lineage_columns.size(); ++i)
                {
                    if (lineage_columns[i] == "_row_id")
                        materialized_row_ids = columns[first_lineage_column + i];
                    else
                        materialized_last_updated_sequence_numbers = columns[first_lineage_column + i];
                }

                columns.resize(first_lineage_column);
                chunk.setColumns(std::move(columns), num_rows);
            }

            /// The order is important, hive partition columns must be added before virtual columns
            /// because they are part of the schema
            if (!read_from_format_info.hive_partition_columns_to_read_from_file_path.empty())
            {
                HivePartitioningUtils::addPartitionColumnsToChunk(
                    chunk,
                    read_from_format_info.hive_partition_columns_to_read_from_file_path,
                    path,
                    format_settings,
                    read_context);
            }

            const String * iceberg_metadata_file_path = nullptr;
            std::optional<UInt64> last_updated_sequence_number;
            std::optional<UInt64> first_row_id;
#if USE_AVRO
            if (const auto * iceberg_info = dynamic_cast<const IcebergDataObjectInfo *>(object_info.get()))
            {
                iceberg_metadata_file_path = &iceberg_info->info.data_object_file_path_key.serialize();
                first_row_id = iceberg_info->info.first_row_id;
                if (first_row_id.has_value())
                    last_updated_sequence_number = iceberg_info->info.sequence_number;
            }
#endif

            std::optional<size_t> object_size;
            if (object_info->isArchive())
                object_size = object_info->fileSizeInArchive();
            else if (object_metadata->is_size_known)
                object_size = object_metadata->size_bytes;

            FailPointInjection::pauseFailPoint(FailPoints::object_storage_source_pause_before_virtual_columns);

            /// `_headers` is added along with the other virtual columns, in the order they are requested in,
            /// which is the order of the columns in the header of the source.
            std::optional<Map> http_response_headers;
            if (responseHeadersRequested(*configuration, read_from_format_info))
                http_response_headers = tryGetHeadersFromReadBuffer(reader.readBuffer()).value_or(objectAttributesToMap(object_metadata->attributes));

            VirtualColumnUtils::addRequestedFileLikeStorageVirtualsToChunk(
                chunk,
                read_from_format_info.requested_virtual_columns,
                {
                    .path = path,
                    .storage_id = storage_id,
                    .size = object_size,
                    .filename = &filename,
                    /// Report an unknown modification time (e.g. a web object whose HTTP response has no
                    /// `Last-Modified` header) as `NULL` in `_time`, not as the default epoch `1970-01-01`.
                    .last_modified = object_metadata->is_last_modified_known
                        ? std::optional<Poco::Timestamp>(object_metadata->last_modified)
                        : std::nullopt,
                    .etag = &(object_metadata->etag),
                    .tags = &(object_metadata->tags),
                    .data_lake_snapshot_version = file_iterator->getSnapshotVersion(),
                    .iceberg_metadata_file_path = iceberg_metadata_file_path,
                    .last_updated_sequence_number = last_updated_sequence_number,
                    .first_row_id = first_row_id,
                    .materialized_row_ids = materialized_row_ids,
                    .materialized_last_updated_sequence_numbers = materialized_last_updated_sequence_numbers,
                    .http_response_headers = http_response_headers ? &*http_response_headers : nullptr,
                },
                read_context,
                format_settings);

            if (lazy_row_index_registry)
            {
                /// Lazy materialization: append the `__global_row_index` column, which combines the
                /// index of the file within the query with the physical row number within the file.
                if (!current_file_index)
                    current_file_index = lazy_row_index_registry->registerFile(object_info);

                auto row_numbers_info = chunk.getChunkInfos().get<ChunkInfoRowNumbers>();
                if (!row_numbers_info)
                    /// Only the Parquet reader provides physical row numbers. This is reachable for a
                    /// mixed-format Iceberg snapshot (the table-level format is Parquet, but an individual
                    /// data file has a different format), which is discovered only at read time because the
                    /// file list is built dynamically. Report an actionable error instead of failing later.
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                        "Lazy materialization requires physical row numbers from the format reader, "
                        "but file {} (format {}) does not provide them. "
                        "Disable the query_plan_optimize_lazy_materialization_for_object_storage setting to read such data.",
                        object_info->getPath(), object_info->getFileFormat().value_or(configuration->format));

                const auto & applied_filter = row_numbers_info->applied_filter;
                size_t num_indices = applied_filter.has_value() ? applied_filter->size() : num_rows;
                if (row_numbers_info->row_num_offset + num_indices > LazyObjectStorageFileRegistry::MAX_ROWS_PER_FILE)
                    throw Exception(ErrorCodes::TOO_MANY_ROWS,
                        "File {} has too many rows for lazy materialization. "
                        "Disable the query_plan_optimize_lazy_materialization_for_object_storage setting",
                        object_info->getPath());

                const UInt64 file_part = *current_file_index << LazyObjectStorageFileRegistry::ROW_INDEX_BITS;
                auto row_index_column = ColumnUInt64::create();
                auto & row_index_data = row_index_column->getData();
                row_index_data.reserve(num_rows);
                for (size_t i = 0; i < num_indices; ++i)
                {
                    if (!applied_filter.has_value() || (*applied_filter)[i])
                        row_index_data.push_back(file_part | (row_numbers_info->row_num_offset + i));
                }

                if (row_index_column->size() != num_rows)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Row numbers of a chunk are inconsistent with the number of rows: {} != {} (file {})",
                        row_index_column->size(), num_rows, object_info->getPath());

                chunk.addColumn(std::move(row_index_column));
            }

            /// Convert any Const columns to full columns before returning.
            /// This is necessary because when chunks with different Const values (e.g., partition columns
            /// from different files in DeltaLake) are squashed together during INSERT, the squashing code
            /// doesn't properly handle merging Const columns with different constant values.
            /// By converting to full columns here, we ensure the values are preserved correctly.
            /// Not for the one chunk of a cached row count (no input format): nothing reads its columns.
            if (chunk.hasColumns() && !(count_in_one_chunk && !reader.getInputFormat()))
            {
                size_t chunk_num_rows = chunk.getNumRows();
                auto columns = chunk.detachColumns();
                for (auto & column : columns)
                {
                    if (column->isConst())
                        column = column->cloneResized(chunk_num_rows)->convertToFullColumnIfConst();
                }
                chunk.setColumns(std::move(columns), chunk_num_rows);
            }

            return chunk;
        }
        /// With TopN dynamic filtering the matched buckets depend on the running threshold, which comes
        /// from the rows of all files the query reads: a row group can end up without a returned row
        /// only because the threshold had excluded it. The key covers just the predicate, so such an
        /// entry would make a later plain read, or one with another `LIMIT` or direction, skip rows.
        /// A file the filter was not applied to (see `createReader`; the reader also declines it for a
        /// file that does not store the sort column) writes them as without TopN - unless the entries of the
        /// TopK key made it skip row groups that the predicate alone would not, or
        /// `use_query_condition_cache_for_top_k` is off, which makes a TopN read (unless statistics-only) not populate the cache at all.
        /// The same holds for the row groups or pages a JOIN runtime filter skipped.
        else if (format_filter_info->condition_hash && !reader.skipped_row_groups_by_top_k_entry
            && !(format_filter_info->top_k_filter && format_filter_info->top_k_filter->filter_rows
                && !read_context->getSettingsRef()[Setting::use_query_condition_cache_for_top_k])
            && !(reader.getInputFormat() && reader.getInputFormat()->isTopKFilterApplied())
            && !(reader.getInputFormat() && reader.getInputFormat()->isJoinRuntimeFilterApplied()))
        {
            const auto & object_info = reader.getObjectInfo();
            const auto query_condition_cache_key = makeQueryConditionCacheKey(*configuration, *object_info, storage_id.uuid);
            if (reader.getInputFormat() && object_info->split_object_read_state)
            {
                finishReadingSplitObjectBucket(*object_info, *reader.getInputFormat(), query_condition_cache_key);
            }
            else
            {
                try
                {
                    const auto * input_format = reader.getInputFormat();
                    if (input_format)
                    {
                        auto buckets_opt = input_format->getMatchedBuckets();

                        if (buckets_opt.has_value())
                        {
                            const auto & matched_groups = buckets_opt->first;
                            size_t total_groups = buckets_opt->second;

                            std::unordered_set<size_t> matched_set(matched_groups.begin(), matched_groups.end());
                            const MarkRanges unmatched_ranges = unmatchedRowGroupRanges(matched_set, total_groups);

                            size_t unmatched_count = total_groups - matched_groups.size();
                            LOG_DEBUG(log,
                                "Query condition cache: storing {}/{} unmatched row groups for condition {} in file {}.",
                                unmatched_count,
                                total_groups,
                                format_filter_info->filter_actions_dag->dumpNames(),
                                object_info->getFileName());

                            /// A reader of one bucket of a split file reports the row groups of the other
                            /// buckets as not matching, although it never read them.
                            const bool read_whole_file
                                = !object_info->file_bucket_info || object_info->file_bucket_info_from_query_condition_cache;
                            if (!unmatched_ranges.empty() && query_condition_cache_key && read_whole_file)
                            {
                                auto query_condition_cache = Context::getGlobalContextInstance()->getQueryConditionCache();
                                query_condition_cache->write(
                                    query_condition_cache_table_id,
                                    *query_condition_cache_key,
                                    *format_filter_info->condition_hash,
                                    format_filter_info->filter_actions_dag->dumpNames(),
                                    unmatched_ranges,
                                    total_groups,
                                    false
                                );
                            }
                        }
                    }
                }
                catch (...)
                {
                    tryLogCurrentException(getLogger("StorageObjectStorageSource"), "Failed to write to query condition cache");
                }
            }
        }

        /// The rows that the format read after its last chunk, but returned in no chunk, e.g. the last row groups of
        /// a Parquet file, if `PREWHERE` filtered out all their rows.
        if (const auto * input_format = reader.getInputFormat())
        {
            auto [rows_read, bytes_read] = input_format->getApproxRowsAndBytesReadAfterLastChunk();
            if (rows_read || bytes_read)
                progress(rows_read, bytes_read);
        }

        /// TopN dynamic filtering: such an entry must never land under the plain predicate key (see
        /// above), but it is sound under the TopK key (`ObjectStorageTopKQueryConditionCacheKey`), which
        /// only the same TopN over the same set of files consults: the threshold only ever tightens
        /// towards the final one and `__topKFilter` keeps ties, so a row group that returned no row, or
        /// whose best returned value sorts strictly beyond the threshold, holds no row of the result - a
        /// rerun reading only the other row groups finds the same top-K. The rows of this file may still
        /// wait for the sorting transforms, so the verdict is made only when the source is destroyed,
        /// against the final threshold (see `writePendingTopKQueryConditionCacheEntries`). A cancelled
        /// read may stop before it has seen every row group, and the ones it has not read report no
        /// matching rows either, so it writes nothing.
        if (reader.use_top_k_query_condition_cache_key && reader.getInputFormat() && !isCancelled()
            && !reader.getInputFormat()->isJoinRuntimeFilterApplied())
        {
            const auto * input_format = reader.getInputFormat();
            const auto query_condition_cache_key = makeQueryConditionCacheKey(*reader.getObjectInfo(), configuration->isDataLakeConfiguration());
            auto buckets_opt = input_format->getMatchedBuckets();
            if (query_condition_cache_key && buckets_opt.has_value())
                pending_top_k_query_condition_cache_entries.push_back(PendingTopKQueryConditionCacheEntry{
                    .cache_file_key = *query_condition_cache_key,
                    .total_row_groups = buckets_opt->second,
                    .matched_row_groups = std::move(buckets_opt->first),
                    .best_values = input_format->getTopKBestValuesOfBuckets()});
        }

        if (reader.getInputFormat() && read_context->getSettingsRef()[Setting::use_cache_for_count_from_files]
            && !format_filter_info->hasFilter()
            && !reader.getInputFormat()->isJoinRuntimeFilterApplied()
            && !hasAttachedDeletes(*reader.getObjectInfo())
            && !reader.getObjectInfo()->rows_to_read
            && !reader.getObjectInfo()->file_bucket_info
            && !reader.getObjectInfo()->read_bounded_by_listed_size
            && !reader.getInputFormat()->isMinMaxFromStatisticsApplied())
            addNumRowsToCache(*reader.getObjectInfo(), total_rows_in_file);

        /// This marks the end of a reader, not of a distributed task: a task skipped before a reader is
        /// created (e.g. an empty file with `skip_empty_files`) logs nothing here, and an archive task
        /// expanded into several entries logs once per entry. The row count is after filtering.
        LOG_TRACE(
            log,
            "Finished reading object {} ({} rows after filtering)",
            reader.getObjectInfo()->getIdentifier(),
            total_rows_in_file);

        total_rows_in_file = 0;
        addFinishedObjectBytes(*reader.getObjectInfo());

        {
            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ObjectStorageReaderWaitMicroseconds);
            reader = takeNextReader(/*created_ahead_first=*/ true);
        }
        current_file_index.reset();

        if (!reader)
            break;

        ++total_files_read;
        addTotalRowsApproxFromMetadata(*reader.getObjectInfo());
        createReaderAhead();
    }

    stopReading();
    /// The iterator knows the totals at the latest when it has returned its last object.
    addScanTotalsFromIterator();
    rows_to_read_counter.reportTotal();
    return {};
}

void StorageObjectStorageSource::finishReadingSplitObjectBucket(
    const ObjectInfo & object_info,
    const IInputFormat & input_format,
    const std::optional<String> & query_condition_cache_key)
{
    /// A bucket reader reports the row groups of the other buckets as not matching, although it has not read them, and a
    /// row group that is in no bucket was dropped by the query condition cache entry for the same condition.
    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> matched_buckets;
    if (query_condition_cache_key && !isCancelled())
        matched_buckets = input_format.getMatchedBuckets();

    auto & state = *object_info.split_object_read_state;
    size_t total_row_groups = 0;
    std::unordered_set<size_t> matched_row_groups;
    {
        std::lock_guard lock(state.mutex);
        if (matched_buckets && state.can_write_query_condition_cache)
        {
            state.total_row_groups = matched_buckets->second;
            state.matched_row_groups.insert(matched_buckets->first.begin(), matched_buckets->first.end());
        }
        else
        {
            state.can_write_query_condition_cache = false;
        }

        ++state.buckets_read;
        if (state.buckets_read < state.num_buckets || !state.can_write_query_condition_cache)
            return;

        total_row_groups = state.total_row_groups;
        matched_row_groups = std::move(state.matched_row_groups);
    }

    const MarkRanges unmatched_ranges = unmatchedRowGroupRanges(matched_row_groups, total_row_groups);
    if (unmatched_ranges.empty())
        return;

    LOG_DEBUG(log,
        "Query condition cache: storing {}/{} unmatched row groups for condition {} in file {}.",
        total_row_groups - matched_row_groups.size(),
        total_row_groups,
        format_filter_info->filter_actions_dag->dumpNames(),
        object_info.getFileName());

    Context::getGlobalContextInstance()->getQueryConditionCache()->write(
        query_condition_cache_table_id,
        *query_condition_cache_key,
        *format_filter_info->condition_hash,
        format_filter_info->filter_actions_dag->dumpNames(),
        unmatched_ranges,
        total_row_groups,
        false);
}

void StorageObjectStorageSource::addScanTotalsFromIterator()
{
    auto totals = file_iterator->takeScanTotals();
    if (!totals)
        return;

    if (totals->rows)
        addTotalRowsApprox(*totals->rows);
    addTotalBytes(totals->bytes);
}

void StorageObjectStorageSource::addFinishedObjectBytes(const ObjectInfo & object_info)
{
    /// As in `addTotalRowsApproxFromMetadata`: an object split between several readers, or read once more
    /// for lazy materialization, would be counted more than once.
    if (object_info.file_bucket_info && !object_info.file_bucket_info_from_query_condition_cache)
    {
        /// The sources of one read take all the buckets of an object that is split for them
        /// (see `DeferredObjectSplit`), so such an object is counted once, with the last of its buckets.
        const auto & split_state = object_info.split_object_read_state;
        if (!split_state || split_state->buckets_finished.fetch_add(1, std::memory_order_relaxed) + 1 != split_state->num_buckets)
            return;
    }
    if (object_info.rows_to_read)
        return;
    /// The size in the metadata of an archive member is the size of the whole archive.
    if (object_info.isArchive())
        return;

    /// The size in the table metadata first: it is what the totals of a scan are made of.
    if (auto size = object_info.getFileSizeHint())
        ProfileEvents::increment(ProfileEvents::ObjectStorageFinishedObjectsBytes, *size);
    else if (auto metadata = object_info.getObjectMetadata(); metadata && metadata->is_size_known)
        ProfileEvents::increment(ProfileEvents::ObjectStorageFinishedObjectsBytes, metadata->size_bytes);
}

void StorageObjectStorageSource::addTotalRowsApproxFromMetadata(const ObjectInfo & object_info)
{
    /// A file split into buckets is read by several readers, so its number of rows would be counted
    /// once per bucket. Buckets which only leave out the row groups the query condition cache proved
    /// to have no match are read by a single reader. A lazily materialized read only reads the rows
    /// already counted by the main read.
    if (object_info.file_bucket_info && !object_info.file_bucket_info_from_query_condition_cache)
        return;
    if (object_info.rows_to_read)
        return;

    if (auto num_rows = object_info.getNumRowsHint())
        addTotalRowsApprox(*num_rows);
}

void StorageObjectStorageSource::addNumRowsToCache(const ObjectInfo & object_info, size_t num_rows)
{
    /// The cache key does not include the compression method. Under an explicit `compression_method` the
    /// same object can decode differently (or fail) through another definition with a different codec,
    /// so only row counts read with the codec derived from the path are cached.
    if (!isCompressionMethodHintAuto(configuration->compression_method))
        return;

    if (!canUseNumRowsFromSchemaCache(format_settings, read_context))
        return;

    const auto cache_key = getKeyForSchemaCache(
        getUniqueStoragePathIdentifier(*configuration, object_info),
        object_info.getFileFormat().value_or(configuration->format),
        format_settings,
        read_context);
    schema_cache.addNumRows(
        cache_key,
        num_rows,
        getColumnNamesHashForNumRowsCache(
            object_info.getFileFormat().value_or(configuration->format),
            format_settings,
            read_from_format_info.format_header,
            read_context));
}

StorageObjectStorageSource::ReaderHolder StorageObjectStorageSource::createReader(bool prefetch_input_format)
{
    /// One at a time: a task of the source may be creating a reader ahead, with the same members.
    std::lock_guard lock(create_reader_mutex);
    if (rows_to_read_total)
        rows_to_read_total->startFile();
    auto result = createReader(
        0,
        storage_id,
        query_condition_cache_table_id,
        file_iterator,
        configuration,
        object_storage,
        read_from_format_info,
        format_settings,
        read_context,
        &schema_cache,
        log,
        max_block_size,
        parser_shared_resources,
        format_filter_info,
        need_only_count,
        count_in_one_chunk,
        top_k_query_condition_cache_key,
        prefetch_input_format);

    if (!result)
    {
        if (rows_to_read_total)
            rows_to_read_total->takeBackStartFileAtEnd();
        readers_ahead->no_more_files.store(true, std::memory_order_relaxed);
    }
    return result;
}

StorageObjectStorageSource::ReaderHolder StorageObjectStorageSource::createReader(
    size_t processor,
    const StorageID & storage_id,
    const UUID & query_condition_cache_table_id,
    const std::shared_ptr<IObjectIterator> & file_iterator,
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage,
    ReadFromFormatInfo & read_from_format_info,
    const std::optional<FormatSettings> & format_settings,
    const ContextPtr & context_,
    SchemaCache * schema_cache,
    const LoggerPtr & log,
    size_t max_block_size,
    FormatParserSharedResourcesPtr parser_shared_resources,
    FormatFilterInfoPtr format_filter_info,
    bool need_only_count,
    bool count_in_one_chunk,
    ObjectStorageTopKQueryConditionCacheKeyPtr top_k_query_condition_cache_key,
    bool prefetch_input_format)
{
    ObjectInfoPtr object_info;
    /// Replaced by `format_filter_info_tracking_best_values` of the TopK key for a file that uses the key.
    const FormatFilterInfoPtr query_format_filter_info = format_filter_info;
    bool use_top_k_query_condition_cache_key = false;
    bool skipped_row_groups_by_top_k_entry = false;
    auto query_settings = configuration->getQuerySettings(context_);

    /// TopN dynamic filtering compares the values the reader returns against a threshold made
    /// from the values the query sorts by, so it may only be applied to a file where the two are
    /// the same. They are not where a data lake rewrites the file's columns after the reader:
    /// schema evolution renames and casts them (and a column of the file may carry the name
    /// another column has in the current schema), and an identity-partitioned column takes the
    /// value the manifest defines for it, whatever the file stores. A file with an initial schema
    /// but no schema transform (an Iceberg file with equality deletes in the current schema) is
    /// read under the current names, and deletes only remove rows after the reader.
    auto is_top_k_filter_allowed = [&](const ObjectInfoPtr & object) -> bool
    {
        if (!format_filter_info || !format_filter_info->top_k_filter)
            return false;
        /// Only the Parquet and Vortex readers consume the filter, and a data lake table can also contain
        /// files of other formats (e.g. ORC in Iceberg). Such a file is read as without TopN, so it keeps
        /// using the query condition cache.
        const auto file_format = object->getFileFormat().value_or(configuration->format);
        if (!boost::iequals(file_format, "Parquet") && !boost::iequals(file_format, "Vortex"))
            return false;
        if (object->data_lake_metadata && object->data_lake_metadata->schema_transform)
            return false;
        if (configuration->getSchemaTransformer(context_, object))
            return false;
#if USE_AVRO
        if (const auto * iceberg_info = dynamic_cast<const IcebergDataObjectInfo *>(object.get()))
        {
            const auto & sort_column = format_filter_info->top_k_filter->column_name;
            for (const auto & column : iceberg_info->info.identity_partition_columns)
                for (const auto & site : column.injection_sites)
                    if (site.first == sort_column)
                        return false;
        }
#endif
        return true;
    };

    /// Entries under the plain predicate key are only written by reads of files without TopN dynamic
    /// filtering (see `generate`), so they apply to a file read with it as well. A TopN read consults
    /// them only while `use_query_condition_cache_for_top_k` is on: that setting makes TopK reads neither
    /// consult nor populate the cache - also for the files that do not apply the filter.
    /// With the TopK key of this query (`ObjectStorageTopKQueryConditionCacheKey`, made only while the
    /// setting is on), a file also consults the entries a previous run of the same TopN over the same
    /// set of files has written. They tell which row groups hold no row of the result, which holds whether
    /// or not this file applies the filter. A row group may be skipped iff either verdict excludes it.
    /// A statistics-only TopN read (`filter_rows = false`) is a plain read for the cache.
    const bool use_query_condition_cache_for_top_k = context_->getSettingsRef()[Setting::use_query_condition_cache_for_top_k];
    QueryConditionCachePtr query_condition_cache;
    if ((format_filter_info && format_filter_info->condition_hash) || top_k_query_condition_cache_key)
        query_condition_cache = Context::getGlobalContextInstance()->getQueryConditionCache();

    std::shared_ptr<NamesAndTypesList> initial_schema;
    bool reads_file_under_own_names = false;
    bool object_read_authorized = false;

    while (true)
    {
        /// The previous object was skipped without reading (it is empty, it does not exist,
        /// or the query condition cache tells that none of its rows match).
        if (object_info)
            addFinishedObjectBytes(*object_info);

        object_info = file_iterator->next(processor);

        if (!object_info || object_info->getPath().empty())
            return {};
        object_read_authorized = false;
        if (!object_info->getObjectMetadata())
        {
            bool with_tags = read_from_format_info.requested_virtual_columns.contains("_tags");
            const auto & path = object_info->isArchive() ? object_info->getPathToArchive() : object_info->getPath();
            auto metadata_object = object_info->relative_path_with_metadata;
            metadata_object.relative_path = path;

            std::optional<ObjectMetadata> metadata_from_table;
            if (!with_tags
                && !read_from_format_info.requested_virtual_columns.contains("_etag")
                && !read_from_format_info.requested_virtual_columns.contains("_time")
                && !query_settings.ignore_non_existent_file)
                metadata_from_table = tryMakeObjectMetadataFromTableRecords(*configuration, *object_info, storage_id);

            /// The iterator already has the metadata of the archive it opened. Reuse it for every entry
            /// instead of sending a `HEAD` per match. A listing may lack tags and response headers.
            if (object_info->isArchive() && !with_tags && !responseHeadersRequested(*configuration, read_from_format_info))
            {
                const auto & entry = assert_cast<const ArchiveIterator::ObjectInfoInArchive &>(*object_info);
                object_info->relative_path_with_metadata.metadata = entry.archive_object->getObjectMetadata();
            }
            else if (metadata_from_table)
            {
                object_info->setObjectMetadata(*metadata_from_table);
                letPositionDeletesUseTableRecords(*object_info, configuration, storage_id);
            }
            else if (query_settings.ignore_non_existent_file)
            {
                auto metadata = tryGetObjectMetadataForRead(*object_storage, metadata_object, with_tags);
                if (!metadata)
                    continue;

                object_info->setObjectMetadata(metadata.value());
                object_read_authorized = true;
            }
            else
            {
                object_info->setObjectMetadata(getObjectMetadataForRead(*object_storage, metadata_object, with_tags));
                object_read_authorized = true;
            }

            /// A file of `sftpCluster` is read up to the size that the listing on the initiator has given, as `sftp`
            /// reads it, even if the file has changed since (see `StorageObjectStorageCluster::getTaskIteratorExtension`).
            if (object_storage->getType() == ObjectStorageType::SFTP && !object_info->isArchive() && !metadata_from_table)
            {
                if (auto listed_size = object_info->getFileSizeHint())
                {
                    auto metadata = *object_info->getObjectMetadata();
                    metadata.size_bytes = *listed_size;
                    metadata.is_size_known = true;
                    object_info->setObjectMetadata(metadata);
                }
            }
        }

        /// `SFTPObjectStorage::readObject` reads a file only up to its size in the metadata, see `read_bounded_by_listed_size`.
        if (object_storage->getType() == ObjectStorageType::SFTP)
            object_info->read_bounded_by_listed_size = true;

        if (query_settings.skip_empty_files && object_info->getObjectMetadata()->size_bytes == 0
            && object_info->getObjectMetadata()->is_size_known)
            continue;

        /// Before the shortcuts below that answer from a cache without reading the object (the query condition cache,
        /// the row-count cache), see `authorizeObjectRead`.
        if (!object_read_authorized && object_storage->getType() == ObjectStorageType::GCS)
        {
            auto metadata_object = object_info->relative_path_with_metadata;
            metadata_object.relative_path = object_info->isArchive() ? object_info->getPathToArchive() : object_info->getPath();
            if (!authorizeObjectRead(*object_storage, metadata_object, /* must_exist */ !query_settings.ignore_non_existent_file))
                continue;
            object_read_authorized = true;
        }

        /// A file the iterator has split into buckets is read in parts, and an entry describes a whole file.
        /// The key is final once the iterator has returned an object (see `ObjectStorageTopKQueryConditionCacheKey`).
        use_top_k_query_condition_cache_key = top_k_query_condition_cache_key && top_k_query_condition_cache_key->condition_hash
            && !object_info->file_bucket_info;
        skipped_row_groups_by_top_k_entry = false;
        format_filter_info = use_top_k_query_condition_cache_key && top_k_query_condition_cache_key->format_filter_info_tracking_best_values
            ? top_k_query_condition_cache_key->format_filter_info_tracking_best_values
            : query_format_filter_info;

        /// A file with a schema transform is read under the column names it was written with, and the cache entries of the
        /// plain predicate are not scoped by schema.
        initial_schema = configuration->getInitialSchemaByPath(context_, object_info);
        reads_file_under_own_names
            = initial_schema && object_info->data_lake_metadata && object_info->data_lake_metadata->schema_transform;

        const bool consult_plain_condition = !reads_file_under_own_names && format_filter_info && format_filter_info->condition_hash
            && (use_query_condition_cache_for_top_k || !format_filter_info->top_k_filter
                || !format_filter_info->top_k_filter->filter_rows);

        if (query_condition_cache && !object_info->file_bucket_info && (consult_plain_condition || use_top_k_query_condition_cache_key))
        {
            /// The entries of the plain predicate are kept for a table without a UUID as well, under the key
            /// and the `table_id` for files (see `QueryConditionCache::getTableIdForFileEntries`). The TopK key
            /// is made only for a table with a UUID, for which both are the same as the ones of the TopK entries.
            const auto query_condition_cache_key = makeQueryConditionCacheKey(*configuration, *object_info, storage_id.uuid);

            /// One logical consultation, so it emits one `QueryConditionCacheHits` / `Misses` event
            /// however many keys are probed.
            std::optional<QueryConditionCache::MatchingMarks> matching_marks;
            auto merge_matching_marks = [&](std::optional<QueryConditionCache::MatchingMarks> marks)
            {
                if (!marks)
                    return;
                if (!matching_marks)
                    matching_marks = std::move(marks);
                else if (matching_marks->size() == marks->size())
                    for (size_t i = 0; i < marks->size(); ++i)
                        (*matching_marks)[i] = (*matching_marks)[i] && (*marks)[i];
            };
            if (query_condition_cache_key)
            {
                if (consult_plain_condition)
                    merge_matching_marks(query_condition_cache->read(
                        query_condition_cache_table_id, *query_condition_cache_key, *format_filter_info->condition_hash, /*increment_profile_events=*/false));
                if (use_top_k_query_condition_cache_key)
                {
                    auto marks = query_condition_cache->read(
                        storage_id.uuid, *query_condition_cache_key, *top_k_query_condition_cache_key->condition_hash, /*increment_profile_events=*/false);
                    if (marks)
                    {
                        if (!matching_marks)
                            skipped_row_groups_by_top_k_entry = std::find(marks->begin(), marks->end(), false) != marks->end();
                        else if (matching_marks->size() == marks->size())
                            for (size_t i = 0; i < marks->size() && !skipped_row_groups_by_top_k_entry; ++i)
                                skipped_row_groups_by_top_k_entry = (*matching_marks)[i] && !(*marks)[i];
                    }
                    merge_matching_marks(std::move(marks));
                }
                ProfileEvents::increment(matching_marks ? ProfileEvents::QueryConditionCacheHits : ProfileEvents::QueryConditionCacheMisses);
            }
            if (matching_marks.has_value())
            {
                const auto & marks = *matching_marks;
                size_t total_row_groups = marks.size();
                RowGroupIndices matching_row_groups;
                for (size_t i = 0; i < total_row_groups; ++i)
                    if (marks[i])
                        matching_row_groups.push_back(i);

                size_t dropped_row_groups = total_row_groups - matching_row_groups.size();
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueryConditionCacheSkippedRowGroups, dropped_row_groups);
                LOG_DEBUG(log,
                    "Query condition cache has dropped {}/{} row groups for condition {} in file {}.",
                    dropped_row_groups,
                    total_row_groups,
                    use_top_k_query_condition_cache_key ? top_k_query_condition_cache_key->condition
                                                        : format_filter_info->filter_actions_dag->dumpNames(),
                    object_info->getFileName());

                if (matching_row_groups.empty())
                {
                    ProfileEvents::increment(ProfileEvents::ObjectStorageQueryConditionCacheSkippedFiles);
                    continue;
                }

                auto file_bucket_info = FormatFactory::instance().getFileBucketInfo(
                    object_info->getFileFormat().value_or(configuration->format));
                if (file_bucket_info)
                {
                    auto filtered = file_bucket_info->filterByMatchingRowGroups(matching_row_groups);
                    if (!filtered)
                    {
                        ProfileEvents::increment(ProfileEvents::ObjectStorageQueryConditionCacheSkippedFiles);
                        continue;
                    }
                    object_info->file_bucket_info = std::move(filtered);
                    object_info->file_bucket_info_from_query_condition_cache = true;
                }
            }
        }
        break;
    }

    std::unique_ptr<ReadBuffer> read_buf; /// Destroyed last: `builder` and `source` hold the input format reading it.
    QueryPipelineBuilder builder;
    std::shared_ptr<ISource> source;

    Names row_lineage_columns;

    auto try_get_num_rows_from_cache = [&]() -> std::optional<size_t>
    {
        if (!schema_cache)
            return std::nullopt;

        /// The cached row count is keyed without the compression method, and answering from it never opens
        /// the object. It is only valid when the codec follows from the path (see `addNumRowsToCache`), so an
        /// explicit `compression_method` (including a misspelled one on a table loaded by `ATTACH`, where it is
        /// not rejected) always reads the object as the actual read would.
        if (!isCompressionMethodHintAuto(configuration->compression_method))
            return std::nullopt;

        if (!canUseNumRowsFromSchemaCache(format_settings, context_))
            return std::nullopt;

        const auto cache_key = getKeyForSchemaCache(
            getUniqueStoragePathIdentifier(*configuration, *object_info),
            object_info->getFileFormat().value_or(configuration->format),
            format_settings,
            context_);

        auto get_last_mod_time = [&]() -> std::optional<time_t>
        {
            const auto metadata = object_info->getObjectMetadata();
            /// An unknown modification time (e.g. a web object without a `Last-Modified` header) must not be
            /// reported as the epoch, otherwise the stale cached row count would always look valid. Reporting
            /// it as unavailable makes the count cache re-read the file instead.
            if (!metadata || !metadata->is_last_modified_known)
                return std::nullopt;
            return std::optional<time_t>(metadata->last_modified.epochTime());
        };
        return schema_cache->tryGetNumRows(
            cache_key,
            get_last_mod_time,
            getColumnNamesHashForNumRowsCache(
                object_info->getFileFormat().value_or(configuration->format),
                format_settings,
                read_from_format_info.format_header,
                context_));
    };

    /// Row-level delete transformers need real row values: an equality-delete FilterTransform
    /// evaluates its predicate against column values, but the count-only fast path
    /// (`input_format->needOnlyCount()`) makes the format emit synthetic chunks filled with
    /// default values, so the predicate would filter the wrong rows and count() would come
    /// back wrong. Position deletes and deletion vectors filter by row index, which synthetic
    /// chunks do preserve, but they would still build the huge synthetic chunks only to drop
    /// rows from them, so the fast path is disabled for any attached deletes. This also
    /// covers the count-from-cache shortcut below: a cached per-file row count is keyed only
    /// by path + mtime, both untouched by delete files, so it must not be used either.
    need_only_count = need_only_count && !hasAttachedDeletes(*object_info);

    /// The count-from-cache shortcut builds a `ConstChunkGenerator` without opening the read buffer, so a
    /// requested `_headers` virtual column (the HTTP response headers of the data `GET`) would have to fall
    /// back to the metadata-probe headers (usually a `HEAD`), which can differ from the actual `GET`
    /// response. Skip the shortcut when `_headers` is requested so the real `GET` headers are used.
    const bool headers_requested = responseHeadersRequested(*configuration, read_from_format_info);

    std::optional<size_t> num_rows_from_cache
        = need_only_count && !headers_requested && !object_info->file_bucket_info
            && !object_info->read_bounded_by_listed_size
            && context_->getSettingsRef()[Setting::use_cache_for_count_from_files]
        ? try_get_num_rows_from_cache() : std::nullopt;

    if (num_rows_from_cache)
    {
        /// We should not return single chunk with all number of rows,
        /// because there is a chance that this chunk will be materialized later
        /// (it can cause memory problems even with default values in columns or when virtual columns are requested).
        /// Instead, we use special ConstChunkGenerator that will generate chunks
        /// with max_block_size rows until total number of rows is reached.
        /// One chunk is fine when nothing reads the columns, see `readsOnlyRowCount`.

        auto names_and_types = read_from_format_info.columns_description.getAllPhysical();
        ColumnsWithTypeAndName columns;
        for (const auto & [name, type] : names_and_types)
            columns.emplace_back(type->createColumn(), type, name);
        builder.init(Pipe(std::make_shared<ConstChunkGenerator>(
            std::make_shared<const Block>(columns), *num_rows_from_cache, count_in_one_chunk ? *num_rows_from_cache : max_block_size)));
    }
    else
    {
        const auto format_name = object_info->getFileFormat().value_or(configuration->format);
        row_lineage_columns = getMaterializedRowLineageColumns(*object_info, read_from_format_info, format_name);

        CompressionMethod compression_method = {};
        /// Set by `createReadBuffer`, which does not read a file in an archive.
        object_info->relative_path_with_metadata.read_pinned_to_etag = false;
        auto open_object = [&]
        {
            if (inputFormatDoesNotReadFile(format_name))
            {
                /// `One` produces a single row per object without consuming the underlying `ReadBuffer`.
                read_buf = std::make_unique<EmptyReadBuffer>();
                compression_method = CompressionMethod::None;
            }
            else if (const auto * object_info_in_archive = dynamic_cast<const ArchiveIterator::ObjectInfoInArchive *>(object_info.get()))
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageReadObjects);
                compression_method = chooseCompressionMethod(object_info->getFileName(), configuration->compression_method);
                read_buf = object_info_in_archive->readFile();
            }
            else
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageReadObjects);
                ReadSettings read_settings = context_->getReadSettings();
                /// A from-start read-ahead is wasted on a reader that seeks straight to a footer at the
                /// tail, but it is exactly what a reader that cannot seek consumes.
                read_settings.remote_fs_settings.random_access
                    = FormatFactory::instance().checkIfFormatIsRandomAccessInput(format_name, context_, format_settings);
                read_buf = createReadBuffer(
                    object_info->relative_path_with_metadata, object_storage, context_, log,
                    read_settings, !headers_requested, object_read_authorized);
                /// After `createReadBuffer`, which may fetch the metadata of the object.
                compression_method = chooseCompressionMethodForRead(
                    object_info->relative_path_with_metadata, *object_storage, read_buf, object_info->getFileName(),
                    configuration->compression_method);
            }
        };

        /// A file that may be read from the caches only is opened after it turns out that it can not.
        const auto & settings = context_->getSettingsRef();
        const auto & object_metadata = object_info->relative_path_with_metadata.metadata;
        const bool may_read_from_caches_only = Poco::toLower(format_name) == "parquet" && !object_info->isArchive()
            && chooseCompressionMethod(object_info->getFileName(), configuration->compression_method) == CompressionMethod::None
            && settings[Setting::use_parquet_metadata_cache] && settings[Setting::use_columns_cache]
            && settings[Setting::enable_reads_from_columns_cache] && object_metadata && object_metadata->getContentCacheToken()
            && !need_only_count && !headers_requested && !initial_schema && !hasAttachedDeletes(*object_info)
            && row_lineage_columns.empty() && !object_info->rows_to_read
            && !(format_filter_info
                 && (format_filter_info->prewhere_info || format_filter_info->row_level_filter || format_filter_info->top_k_filter
                     || format_filter_info->need_row_numbers))
            /// The caches do not know the credentials, so a read that `createReadBuffer` may authorize by a `HEAD` opens the object.
            && getCredentialsIdentity(*object_storage).has_value();
        if (!may_read_from_caches_only)
            open_object();

        Block initial_header = read_from_format_info.format_header;
        bool schema_changed = false;

        if (initial_schema)
        {
            Block sample_header;
            for (const auto & [name, type] : *initial_schema)
            {
                sample_header.insert({type->createColumn(), type, name});
            }
            initial_header = sample_header;
            schema_changed = true;
        }

        for (const auto & column_name : row_lineage_columns)
        {
            if (!initial_header.has(column_name))
                initial_header.insert({rowLineageColumnType()->createColumn(), rowLineageColumnType(), column_name});
        }
        std::vector<Iceberg::IdentityPartitionColumn> identity_partition_columns;
        /// The type of each of these values in the schema of this file.
        DataTypes identity_partition_lake_types;
        /// The output of a schema transform does not tell the current types of the lake: a column that the file has
        /// optional stays nullable there even when the current schema requires it.
        Block current_lake_header;
        if (schema_changed)
            current_lake_header = reads_file_under_own_names
                ? Block(object_info->data_lake_metadata->schema_transform->getResultColumns())
                : initial_header;
#if USE_AVRO
        if (const auto * iceberg_info = dynamic_cast<const IcebergDataObjectInfo *>(object_info.get()))
        {
            identity_partition_columns = iceberg_info->info.identity_partition_columns;
            const auto iceberg_metadata = std::dynamic_pointer_cast<const IcebergMetadata>(configuration->getExternalMetadata());
            if (schema_changed && iceberg_metadata)
            {
                const auto & schema_processor = iceberg_metadata->getPersistentComponents().schema_processor;
                const auto schema_id = iceberg_info->info.schema_id_relevant_to_iterator;
                if (schema_processor->hasClickHouseTableSchemaById(schema_id))
                {
                    current_lake_header.clear();
                    for (const auto & [name, type] : *schema_processor->getClickHouseTableSchemaById(schema_id))
                        current_lake_header.insertUnique({type->createColumn(), type, name});
                }
            }
            if (!identity_partition_columns.empty() && iceberg_metadata)
            {
                const auto & schema_processor = iceberg_metadata->getPersistentComponents().schema_processor;
                const auto schema_id = iceberg_info->info.underlying_format_read_schema_id;
                if (schema_processor->hasClickHouseTableSchemaById(schema_id))
                {
                    const auto lake_columns = schema_processor->getClickHouseTableSchemaById(schema_id);
                    for (const auto & column : identity_partition_columns)
                    {
                        auto lake_type = getIdentityPartitionLakeType(column, *lake_columns);
                        /// An older peer sends a field of a struct under its full name only.
                        if (!lake_type)
                            if (const auto source_id = schema_processor->tryGetColumnIDByName(schema_id, column.name))
                                if (const auto field = schema_processor->tryGetFieldCharacteristics(schema_id, *source_id))
                                    lake_type = field->type;
                        identity_partition_lake_types.push_back(std::move(lake_type));
                    }
                }
            }
        }
#endif

        /// Used only for the columns of a data lake that are converted outside the reader.
        FormatSettings file_format_settings;
        if (schema_changed || !identity_partition_columns.empty())
            file_format_settings = format_settings ? *format_settings : getFormatSettings(context_);
        const bool match_names_in_any_case
            = matchesNamesInAnyCase(format_name, file_format_settings, /*has_column_mapper=*/ !reads_file_under_own_names);
        const auto cast_settings = getCastSettingsOfReader(format_name, file_format_settings, match_names_in_any_case);

        bool top_k_filter_allowed = is_top_k_filter_allowed(object_info);
        /// The threshold has the type the query sorts by, so it cannot be compared with a column read under another type.
        if (top_k_filter_allowed && schema_changed)
        {
            const auto & top_k_filter = *format_filter_info->top_k_filter;
            if (const auto read_type = tryGetColumnOrSubcolumnType(initial_header, top_k_filter.column_name))
                top_k_filter_allowed = read_type->equals(*top_k_filter.threshold_tracker->getDataType());
        }

        /// Save stripped filters if we need to apply them as fallback FilterTransforms
        /// later in the pipeline when the file format doesn't support PREWHERE.
        FilterDAGInfoPtr stripped_row_level_filter;
        PrewhereInfoPtr stripped_prewhere_info;

        auto filter_info = [&]() -> FormatFilterInfoPtr
        {
            if (!format_filter_info)
                return nullptr;

            /// The filters use the current column names: apply them after the schema transform, not to the columns of the file.
            if (reads_file_under_own_names)
            {
                stripped_row_level_filter = format_filter_info->row_level_filter;
                stripped_prewhere_info = format_filter_info->prewhere_info;
                return std::make_shared<FormatFilterInfo>(nullptr, format_filter_info->context.lock(), nullptr, nullptr, nullptr);
            }

            /// Check if the actual file format supports PREWHERE. For mixed-format data lake
            /// tables (e.g. Iceberg with Parquet + ORC files), table-level PREWHERE support
            /// may not match the individual file's format capabilities.
            /// See https://github.com/ClickHouse/ClickHouse/issues/96829
            const auto actual_format = object_info->getFileFormat().value_or(configuration->format);
            const bool format_supports_prewhere =
                FormatFactory::instance().checkIfFormatSupportsPrewhere(actual_format, context_, format_settings);

            /// Save filters for fallback FilterTransform when format doesn't support PREWHERE.
            if (!format_supports_prewhere)
            {
                if (format_filter_info->row_level_filter)
                    stripped_row_level_filter = format_filter_info->row_level_filter;
                if (format_filter_info->prewhere_info)
                    stripped_prewhere_info = format_filter_info->prewhere_info;
            }

            /// Null for a file that merely carries equality deletes, although `schema_changed` holds for it.
            const auto schema_transformer = schema_changed ? configuration->getSchemaTransformer(context_, object_info) : nullptr;
            const bool has_schema_transform = schema_transformer != nullptr;

            /// The native ORC reader prunes without supporting PREWHERE, so this does not test `format_supports_prewhere`.
            const bool pruning_dag_retyped = schema_changed && format_filter_info->filter_actions_dag
                && filterCannotPruneAgainst(current_lake_header, initial_header, *format_filter_info->filter_actions_dag);

            /// The reader of a schema-evolved file sees the file's own columns, so it gets the filter over them.
            std::shared_ptr<const ActionsDAG> filter_actions_dag
                = pruning_dag_retyped ? nullptr : format_filter_info->filter_actions_dag;
            const bool filter_over_file_columns = has_schema_transform && filter_actions_dag;
            if (filter_over_file_columns)
                filter_actions_dag = getFilterOverFileColumns(*filter_actions_dag, *schema_transformer);

            auto row_level_filter = format_filter_info->row_level_filter;
            auto prewhere_info = format_filter_info->prewhere_info;
            bool filters_substituted = false;
            /// A filter evaluated inside the reader must see the identity-partitioned columns of this
            /// data file as the manifest defines them, because the file itself need not store them.
            if (format_supports_prewhere && !identity_partition_columns.empty() && !has_schema_transform)
            {
                if (row_level_filter && readsIdentityPartitionColumn(row_level_filter->actions, identity_partition_columns))
                {
                    auto substituted = std::make_shared<FilterDAGInfo>();
                    substituted->actions = substituteIdentityPartitionColumns(
                        row_level_filter->actions, identity_partition_columns, identity_partition_lake_types, cast_settings);
                    substituted->column_name = row_level_filter->column_name;
                    substituted->do_remove_column = row_level_filter->do_remove_column;
                    row_level_filter = std::move(substituted);
                    filters_substituted = true;
                }
                if (prewhere_info && readsIdentityPartitionColumn(prewhere_info->prewhere_actions, identity_partition_columns))
                {
                    auto substituted = std::make_shared<PrewhereInfo>();
                    substituted->prewhere_actions = substituteIdentityPartitionColumns(
                        prewhere_info->prewhere_actions, identity_partition_columns, identity_partition_lake_types, cast_settings);
                    substituted->prewhere_column_name = prewhere_info->prewhere_column_name;
                    substituted->remove_prewhere_column = prewhere_info->remove_prewhere_column;
                    substituted->need_filter = prewhere_info->need_filter;
                    prewhere_info = std::move(substituted);
                    filters_substituted = true;
                }
            }

            if (schema_changed)
            {
                if (auto mapper = configuration->getColumnMapperForObject(object_info))
                {
                    setNameMappingOfQuery(*mapper, *format_filter_info);
                    /// `schema_changed` is true for real schema evolution (a schema-id
                    /// mismatch: renamed / type-changed columns) AND for current-schema
                    /// files that merely carry equality deletes. Strip the reader-side
                    /// filters ONLY for the former: there the old-schema mapper resolves
                    /// field-ids to the file's OLD names while PREWHERE / row-level filter
                    /// reference the CURRENT names, so in-reader evaluation matches nothing
                    /// (re-applied as fallback FilterTransforms after the schema transform
                    /// renames the columns below). For equality-delete-only files
                    /// (getSchemaTransformer() == null, no rename) the mapper already yields
                    /// the current names, so keep the filters in the reader to preserve
                    /// Parquet row-group / page pruning, unless it reads a filtered column
                    /// as a type the filter was not planned on.
                    if (format_supports_prewhere && has_schema_transform)
                    {
                        if (format_filter_info->row_level_filter)
                            stripped_row_level_filter = format_filter_info->row_level_filter;
                        if (format_filter_info->prewhere_info)
                            stripped_prewhere_info = format_filter_info->prewhere_info;
                    }
                    const bool filter_inputs_retyped = format_supports_prewhere && !has_schema_transform
                        && filtersReadRetypedColumns(initial_header, row_level_filter, prewhere_info);
                    if (filter_inputs_retyped)
                    {
                        if (format_filter_info->row_level_filter)
                            stripped_row_level_filter = format_filter_info->row_level_filter;
                        if (format_filter_info->prewhere_info)
                            stripped_prewhere_info = format_filter_info->prewhere_info;
                    }
                    const bool keep_in_reader
                        = format_supports_prewhere && !has_schema_transform && !filter_inputs_retyped;
                    auto result = std::make_shared<FormatFilterInfo>(
                        filter_actions_dag,
                        format_filter_info->context.lock(),
                        mapper,
                        keep_in_reader ? row_level_filter : nullptr,
                        keep_in_reader ? prewhere_info : nullptr);
                    /// `mapper` is scoped to the schema this specific file was written under, so it
                    /// maps field_id -> the column name *that file* used. Keep the current/query-side
                    /// mapper around too (see `current_schema_column_mapper` doc comment) for readers
                    /// that need to resolve query-side filter column names (e.g. GeoParquet spatial
                    /// pruning) back to a field_id.
                    if (filter_over_file_columns)
                        result->current_schema_column_mapper = nullptr;
                    else
                        result->current_schema_column_mapper = format_filter_info->current_schema_column_mapper
                            ? format_filter_info->current_schema_column_mapper
                            : format_filter_info->column_mapper;
                    if (top_k_filter_allowed)
                        result->top_k_filter = format_filter_info->top_k_filter;
                    /// With a schema transform the reader sees the names of the file's schema, which the filters do not use.
                    if (keep_in_reader)
                    {
                        result->join_runtime_filter_predicate = format_filter_info->join_runtime_filter_predicate;
                        result->join_runtime_filter_reads_uncached_column_index
                            = format_filter_info->join_runtime_filter_reads_uncached_column_index;
                    }
                    return result;
                }
            }

            /// There is no shared mapper when the table's configured format is not Parquet, but its
            /// Parquet data files still have to be resolved by field id.
            ColumnMapperPtr column_mapper = format_filter_info->column_mapper;
            if (!column_mapper)
            {
                column_mapper = configuration->getColumnMapperForObject(object_info);
                if (column_mapper)
                    setNameMappingOfQuery(*column_mapper, *format_filter_info);
            }
            else if (std::any_of(
                         identity_partition_columns.begin(),
                         identity_partition_columns.end(),
                         [&](const auto & column)
                         {
                             /// The mapper of the file has no default for the partition source, and it has the defaults of
                             /// the structs that a non-NULL partition value in them makes present.
                             return column_mapper->getIcebergInitialDefaultsOfName(column.name) != nullptr
                                 || (column_mapper->hasIcebergInitialDefaults() && !column.value.isNull()
                                     && std::ranges::any_of(
                                         column.injection_sites, [](const auto & site) { return !site.second.empty(); }));
                         }))
            {
                if (auto per_file_mapper = configuration->getColumnMapperForObject(object_info))
                {
                    setNameMappingOfQuery(*per_file_mapper, *format_filter_info);
                    column_mapper = per_file_mapper;
                }
            }

            if (!format_supports_prewhere)
            {
                auto result = std::make_shared<FormatFilterInfo>(
                    filter_actions_dag,
                    format_filter_info->context.lock(),
                    column_mapper,
                    nullptr, nullptr);
                result->current_schema_column_mapper
                    = filter_over_file_columns ? nullptr : format_filter_info->current_schema_column_mapper;
                if (top_k_filter_allowed)
                    result->top_k_filter = format_filter_info->top_k_filter;
                return result;
            }

            if (filters_substituted || (format_filter_info->top_k_filter && !top_k_filter_allowed)
                || column_mapper != format_filter_info->column_mapper
                || filter_actions_dag != format_filter_info->filter_actions_dag)
            {
                auto result = std::make_shared<FormatFilterInfo>(
                    filter_actions_dag,
                    format_filter_info->context.lock(),
                    column_mapper,
                    row_level_filter, prewhere_info);
                result->current_schema_column_mapper
                    = filter_over_file_columns ? nullptr : format_filter_info->current_schema_column_mapper;
                if (top_k_filter_allowed)
                    result->top_k_filter = format_filter_info->top_k_filter;
                result->join_runtime_filter_predicate = format_filter_info->join_runtime_filter_predicate;
                result->join_runtime_filter_reads_uncached_column_index
                    = format_filter_info->join_runtime_filter_reads_uncached_column_index;
                return result;
            }

            return format_filter_info;
        }();

        if (filter_info && filter_info != format_filter_info)
            filter_info->need_row_numbers = format_filter_info->need_row_numbers;

        if (object_info->rows_to_read)
        {
            /// Lazy materialization: read only the specified rows of this file. The set of rows
            /// differs per file, so make a per-file copy of the (possibly shared) filter info.
            auto filter_info_with_rows = std::make_shared<FormatFilterInfo>(
                filter_info ? filter_info->filter_actions_dag : nullptr,
                context_,
                filter_info ? filter_info->column_mapper : nullptr,
                filter_info ? filter_info->row_level_filter : nullptr,
                filter_info ? filter_info->prewhere_info : nullptr);
            if (filter_info)
                filter_info_with_rows->current_schema_column_mapper = filter_info->current_schema_column_mapper;
            filter_info_with_rows->rows_to_read = object_info->rows_to_read;
            filter_info_with_rows->need_row_numbers = true;
            filter_info = filter_info_with_rows;
        }

        /// A delete transform added to this source's pipeline below reads the physical row numbers
        /// of every chunk out of its `ChunkInfoRowNumbers`, and a format attaches those only when
        /// the filter info asks for them. Ask here, from the same `object_info` the transforms are
        /// built from, rather than relying on the caller having asked: a caller that reads a data
        /// lake object without going through `ReadFromObjectStorageStep` would otherwise assemble
        /// a pipeline whose delete transform has no row numbers to filter by. The same holds for a
        /// requested `_row_number` (or another row-dependent virtual column): it is materialized from
        /// `ChunkInfoRowNumbers` too, and callers like `S3Queue` / `AzureQueue` pass no filter info.
        const bool need_row_numbers = hasAttachedDeletes(*object_info)
            || VirtualColumnUtils::hasRowDependentVirtualColumns(read_from_format_info.requested_virtual_columns);
        if (need_row_numbers && (!filter_info || !filter_info->need_row_numbers))
        {
            auto filter_info_with_row_numbers = std::make_shared<FormatFilterInfo>(
                filter_info ? filter_info->filter_actions_dag : nullptr,
                context_,
                filter_info ? filter_info->column_mapper : nullptr,
                filter_info ? filter_info->row_level_filter : nullptr,
                filter_info ? filter_info->prewhere_info : nullptr);
            if (filter_info)
            {
                filter_info_with_row_numbers->current_schema_column_mapper = filter_info->current_schema_column_mapper;
                filter_info_with_row_numbers->condition_hash = filter_info->condition_hash;
                filter_info_with_row_numbers->rows_to_read = filter_info->rows_to_read;
                filter_info_with_row_numbers->top_k_filter = filter_info->top_k_filter;
                filter_info_with_row_numbers->join_runtime_filter_predicate = filter_info->join_runtime_filter_predicate;
                filter_info_with_row_numbers->join_runtime_filter_reads_uncached_column_index
                    = filter_info->join_runtime_filter_reads_uncached_column_index;
            }
            filter_info_with_row_numbers->need_row_numbers = true;
            filter_info = filter_info_with_row_numbers;
        }

        /// When PREWHERE / row-level filter is stripped from `format_filter_info` (i.e. the
        /// actual file format doesn't support PREWHERE), the format reader will not produce
        /// the input columns of those filters in its output: `read_from_format_info.format_header`
        /// was already adjusted by `updateFormatPrewhereInfo` to reflect the post-PREWHERE
        /// schema, so the format reader treats columns referenced only by PREWHERE as
        /// "consumed" and does not emit them. We need them in the block so the fallback
        /// `FilterTransform`s further down can evaluate `c0 > 10` etc. Re-add any missing
        /// input columns of the stripped DAGs to the reader's sample header.
        ///
        /// Skip this for the schema-changed path: there `initial_header` was set above to
        /// the FULL underlying file schema (`sample_header` from `getInitialSchemaByPath`),
        /// so all file-side columns — including the file-side counterparts of the filter
        /// input columns — are already present and emitted by the reader. The schema
        /// transform that runs below then renames/casts them to query-side names BEFORE
        /// the fallback `FilterTransform`s run, so policies and `PREWHERE` evaluate
        /// against the same names the query planner produced.
        if (!schema_changed)
        {
            auto add_filter_inputs = [&](const ActionsDAG & dag)
            {
                for (const auto & required : dag.getRequiredColumns())
                {
                    if (!initial_header.has(required.name))
                        initial_header.insert({required.type, required.name});
                }
            };
            if (stripped_row_level_filter)
                add_filter_inputs(stripped_row_level_filter->actions);
            if (stripped_prewhere_info)
                add_filter_inputs(stripped_prewhere_info->prewhere_actions);
        }

        /// Columns that only this object contains, e.g. `_change_type` of a CDC file of the Delta Lake change data feed.
        /// Read them only if the query needs them: the schema transform of the object takes them from the file, but it
        /// keeps only the needed columns (see below), and a column it does not consume would pass through it.
        if (!schema_changed && object_info->data_lake_metadata && object_info->data_lake_metadata->additional_file_columns)
        {
            /// A requested subcolumn (e.g. `_change_type.size`) needs its column in storage: the schema transform
            /// extracts the subcolumn from it.
            auto is_column_or_subcolumn = [&](const String & required_name, const String & column_name)
            {
                return required_name == column_name || required_name.starts_with(column_name + ".");
            };
            auto is_needed_by_filter = [&](const ActionsDAG & dag, const String & column_name)
            {
                for (const auto & required : dag.getRequiredColumns())
                {
                    if (is_column_or_subcolumn(required.name, column_name))
                        return true;
                }
                return false;
            };
            auto is_needed = [&](const String & column_name)
            {
                for (const auto & requested : read_from_format_info.requested_columns)
                {
                    if (requested.getNameInStorage() == column_name || is_column_or_subcolumn(requested.name, column_name))
                        return true;
                }
                if (stripped_row_level_filter && is_needed_by_filter(stripped_row_level_filter->actions, column_name))
                    return true;
                return stripped_prewhere_info && is_needed_by_filter(stripped_prewhere_info->prewhere_actions, column_name);
            };
            bool header_extended = false;
            for (const auto & column : *object_info->data_lake_metadata->additional_file_columns)
            {
                if (!initial_header.has(column.name) && is_needed(column.name))
                {
                    initial_header.insert({column.type->createColumn(), column.type, column.name});
                    header_extended = true;
                }
            }

            /// The key condition of a filter info refers to the columns by their positions in the header it is built for
            /// (once), and the filter info of the query is shared by the objects, which have different headers now:
            /// make a copy for this object, with its own key condition.
            if (header_extended && filter_info)
            {
                auto filter_info_for_header = std::make_shared<FormatFilterInfo>(
                    filter_info->filter_actions_dag,
                    context_,
                    filter_info->column_mapper,
                    filter_info->row_level_filter,
                    filter_info->prewhere_info);
                filter_info_for_header->current_schema_column_mapper = filter_info->current_schema_column_mapper;
                filter_info_for_header->condition_hash = filter_info->condition_hash;
                filter_info_for_header->rows_to_read = filter_info->rows_to_read;
                filter_info_for_header->need_row_numbers = filter_info->need_row_numbers;
                filter_info_for_header->top_k_filter = filter_info->top_k_filter;
                filter_info_for_header->min_max_from_statistics = filter_info->min_max_from_statistics;
                filter_info_for_header->keep_filter_column_statistics = filter_info->keep_filter_column_statistics;
                filter_info = filter_info_for_header;
            }
        }

        /// A per-file copy with the PREWHERE of the read measures its steps together with the other files of the read.
        if (filter_info && format_filter_info && filter_info != format_filter_info && filter_info->prewhere_info
            && filter_info->prewhere_info == format_filter_info->prewhere_info)
            filter_info->sharePrewhereStepOrder(*format_filter_info);

        /// A file read under an older schema gets only the columns that the schema transform, pruned to the
        /// needed outputs, still reads. Equality deletes are applied before the transform by the names of the
        /// file's columns, so a file with them is read with its whole schema.
        std::optional<ActionsDAG> iceberg_pruned_transform;
#if USE_AVRO
        const auto * iceberg_object_info = dynamic_cast<const IcebergDataObjectInfo *>(object_info.get());
        if (schema_changed && iceberg_object_info && iceberg_object_info->info.equality_deletes_objects.empty())
        {
            if (auto transform = configuration->getSchemaTransformer(context_, object_info))
            {
                NameSet needed_names_set;
                Names needed_names;
                auto add_needed = [&](const String & needed_name)
                {
                    if (needed_names_set.insert(needed_name).second)
                        needed_names.push_back(needed_name);
                };
                for (const auto & column : read_from_format_info.requested_columns)
                    add_needed(column.getNameInStorage());
                if (stripped_row_level_filter)
                    for (const auto & required : stripped_row_level_filter->actions.getRequiredColumns())
                        add_needed(required.name);
                if (stripped_prewhere_info)
                    for (const auto & required : stripped_prewhere_info->prewhere_actions.getRequiredColumns())
                        add_needed(required.name);

                NameSet output_names;
                for (const auto * output : transform->getOutputs())
                    output_names.insert(output->result_name);

                /// A needed name that is not an output (e.g. a tuple element `t.x`) keeps the whole schema.
                if (std::ranges::all_of(needed_names, [&](const String & name) { return output_names.contains(name); }))
                {
                    ActionsDAG pruned = transform->clone();
                    pruned.removeUnusedActions(needed_names);
                    const auto required_columns = pruned.getRequiredColumns();

                    /// Like `format_header`, the header keeps a column of the file: not every format can read none.
                    if (!required_columns.empty())
                    {
                        NameSet columns_to_read(row_lineage_columns.begin(), row_lineage_columns.end());
                        for (const auto & required : required_columns)
                            columns_to_read.insert(required.name);

                        Block pruned_header;
                        for (const auto & column : initial_header)
                            if (columns_to_read.contains(column.name))
                                pruned_header.insert(column);

                        initial_header = std::move(pruned_header);
                        iceberg_pruned_transform = std::move(pruned);
                    }
                }
            }
        }
#endif

        chassert(object_info->getObjectMetadata().has_value());

        LOG_DEBUG(
            log,
            "Reading object '{}', size: {} bytes, with format: {}",
            object_info->getPath(),
            object_info->getObjectMetadata()->size_bytes,
            format_name);

        logIcebergFileStats(object_info, log);

        std::optional<FormatSettings> ordered_format_settings;
#if USE_AVRO
        if (const auto * iceberg_object = dynamic_cast<const IcebergDataObjectInfo *>(object_info.get());
            iceberg_object && iceberg_object->usesStreamingPositionDeletes(context_))
        {
            ordered_format_settings = format_settings ? *format_settings : getFormatSettings(context_);
            ordered_format_settings->parquet.preserve_order = true;
        }
#endif
        const auto & object_format_settings = ordered_format_settings ? ordered_format_settings : format_settings;

        /// The metadata of the object identifies its version for the metadata caches of Parquet
        /// and Vortex files and for the columns cache.
        auto make_object_with_metadata = [&]() -> std::optional<RelativePathWithMetadata>
        {
            const String format_name_lower = Poco::toLower(format_name);
            const bool format_caches_by_version
                = (format_name_lower == "parquet" && (settings[Setting::use_parquet_metadata_cache] || settings[Setting::use_columns_cache]))
                || (format_name_lower == "vortex" && settings[Setting::use_vortex_metadata_cache]);
            if (!format_caches_by_version || !object_info->getObjectMetadata()->getContentCacheToken().has_value())
                return std::nullopt;
            std::optional<RelativePathWithMetadata> object_with_metadata = object_info->relative_path_with_metadata;
            if (object_info->isArchive())
                object_with_metadata->relative_path = getArchiveEntryKey(object_info->getPath(), object_info->archive_entry_index);
            /// The relative path alone does not identify the object: another bucket, container or
            /// endpoint can have an object with the same key and version token. The path qualified by
            /// the storage has only the host of the URL, so the description of the object storage
            /// adds the scheme and the endpoint after the addressing style is resolved. An object that
            /// any of several URLs can serve has no identity, see `webObjectHasSeveralURLs`.
            if (object_storage->getType() != ObjectStorageType::Web)
                object_with_metadata->path_for_content_cache
                    = getObjectStorageHash(*object_storage) + ":" + getUniqueStoragePathIdentifier(*configuration, *object_info);
            else if (const auto & web_object_storage = assert_cast<const WebObjectStorage &>(*object_storage);
                     !webObjectHasSeveralURLs(*object_with_metadata, web_object_storage))
                object_with_metadata->path_for_content_cache = getWebObjectIdentity(*object_with_metadata, web_object_storage);
            /// The metadata from a listing proves only the permission to list the objects, not to read them.
            auto credentials_identity = getCredentialsIdentity(*object_storage);
            if (!credentials_identity && object_read_authorized)
                credentials_identity = String{};
            object_with_metadata->credentials_identity_for_content_cache = std::move(credentials_identity);
            if (auto table_uuid = getColumnsCacheTableUUIDOfExternalFile(storage_id))
            {
                object_with_metadata->storage_type_for_content_cache = configuration->getType();
                object_with_metadata->table_uuid_for_content_cache = *table_uuid;
            }
            return object_with_metadata;
        };

#if USE_PARQUET
        if (may_read_from_caches_only && filter_info == format_filter_info && !(filter_info && filter_info->need_row_numbers)
            && !schema_changed && !(object_info->data_lake_metadata && object_info->data_lake_metadata->schema_transform)
            && !configuration->getSchemaTransformer(context_, object_info) && identity_partition_columns.empty()
            && !read_from_format_info.columns_description.hasDefaults())
        {
            if (auto input_format_from_caches = ParquetFullyCachedInputFormat::tryCreate(
                    std::make_shared<const Block>(initial_header),
                    object_format_settings ? *object_format_settings : getFormatSettings(context_),
                    filter_info,
                    make_object_with_metadata(),
                    object_info->file_bucket_info,
                    read_from_format_info.map_columns_read_by_keys,
                    read_from_format_info.map_columns_read_by_values,
                    context_))
            {
                if (context_->hasQueryContext() && settings[Setting::log_queries])
                    context_->getQueryContext()->addQueryFactoriesInfo(Context::QueryLogFactories::Format, format_name);
                ProfileEvents::increment(ProfileEvents::EngineFileLikeReadFiles);
                ReaderHolder result(object_info, std::move(input_format_from_caches), read_from_format_info.requested_columns);
                result.use_top_k_query_condition_cache_key = use_top_k_query_condition_cache_key;
                result.skipped_row_groups_by_top_k_entry = skipped_row_groups_by_top_k_entry;
                return result;
            }
        }
#endif
        if (may_read_from_caches_only)
            open_object();

        InputFormatPtr input_format;
        if (auto object_with_metadata = make_object_with_metadata())
        {
            input_format = FormatFactory::instance().getInputWithMetadata(
                format_name,
                *read_buf,
                initial_header,
                context_,
                max_block_size,
                object_with_metadata,
                object_format_settings,
                parser_shared_resources,
                filter_info,
                object_storage->isRemote(),
                compression_method,
                need_only_count,
                std::nullopt /*min_block_size_bytes*/,
                std::nullopt /*min_block_size_rows*/,
                std::nullopt /*max_block_size_bytes*/);
        }
        else
        {
            input_format = FormatFactory::instance().getInput(
            format_name,
            *read_buf,
            initial_header,
            context_,
            max_block_size,
            object_format_settings,
            parser_shared_resources,
            filter_info,
            object_storage->isRemote(),
            compression_method,
            need_only_count);
        }

        input_format->setBucketsToRead(object_info->file_bucket_info);
        input_format->setSerializationHints(read_from_format_info.serialization_hints);
        /// The header of a file with another schema has the names of that schema.
        if (!schema_changed)
            input_format->setMapColumnsReadByOneSide(
                read_from_format_info.map_columns_read_by_keys, read_from_format_info.map_columns_read_by_values);

        if (need_only_count)
            input_format->needOnlyCount();

        builder.init(Pipe(input_format));

        if (!identity_partition_columns.empty())
        {
            if (auto dag = buildIdentityPartitionColumnsDag(
                    builder.getHeader(), identity_partition_columns, identity_partition_lake_types, cast_settings))
            {
                auto actions = std::make_shared<ExpressionActions>(std::move(*dag));
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<ExpressionTransform>(header, actions);
                });
            }
        }

        configuration->addDeleteTransformers(object_info, builder, object_format_settings, parser_shared_resources, context_);

        if (object_info->data_lake_metadata
            && object_info->data_lake_metadata->excluded_rows
            && object_info->data_lake_metadata->excluded_rows->size() > 0)
        {
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<DeletionVectorTransform>(header, object_info->data_lake_metadata->excluded_rows);
            });
        }

        if (object_info->data_lake_metadata && object_info->data_lake_metadata->selected_rows)
        {
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<DeletionVectorTransform>(
                    header, object_info->data_lake_metadata->selected_rows, /* rows_are_selection */ true);
            });
        }

        std::optional<ActionsDAG> schema_transform;
        if (object_info->data_lake_metadata && object_info->data_lake_metadata->schema_transform)
        {
            schema_transform = object_info->data_lake_metadata->schema_transform->clone();
            /// Preserve filter-input columns through the data lake schema transform. The
            /// fallback `FilterTransform`s below evaluate against query-side names, so
            /// the schema_transform must continue to output any column referenced by
            /// `stripped_row_level_filter` / `stripped_prewhere_info`, not just those
            /// in `requested_columns` (which is post-`PREWHERE` and excludes filter
            /// inputs). For non-stripped (Parquet) reads the filter columns aren't
            /// referenced after the format reader so this is a no-op.
            ///
            /// The columns in storage: the requested subcolumns are extracted from them after the transform.
            Names needed_names;
            for (const auto & column : read_from_format_info.requested_columns)
                needed_names.push_back(column.getNameInStorage());
            auto add_filter_required_names = [&needed_names](const ActionsDAG & dag)
            {
                for (const auto & required : dag.getRequiredColumns())
                    needed_names.push_back(required.name);
            };
            if (stripped_row_level_filter)
                add_filter_required_names(stripped_row_level_filter->actions);
            if (stripped_prewhere_info)
                add_filter_required_names(stripped_prewhere_info->prewhere_actions);
            addRequestedSubcolumns(*schema_transform, read_from_format_info.requested_columns, builder.getHeader(), context_);
            /// A file read under its own schema has all its columns as inputs, as in the `getSchemaTransformer` case below.
            if (!schema_changed)
                schema_transform->removeUnusedActions(needed_names);
        }
        if (!schema_transform)
        {
            if (iceberg_pruned_transform)
                schema_transform = std::move(iceberg_pruned_transform);
            else if (auto transform = configuration->getSchemaTransformer(context_, object_info))
                schema_transform = transform->clone();
        }

        /// The schema transform materializes the fields that the file does not have: count them in the chunk-size estimate
        /// of the format. Both calls precede the first read of the format.
        if (schema_transform)
            input_format->setBytesPerRowAddedAfterReading(bytesPerRowOfMaterializedConstants(*schema_transform));

        if (prefetch_input_format)
            input_format->prefetch();

        if (schema_transform.has_value())
        {
            for (const auto & column_name : row_lineage_columns)
            {
                const auto & input = schema_transform->addInput(column_name, rowLineageColumnType());
                schema_transform->getOutputs().push_back(&input);
            }

            auto schema_modifying_actions = std::make_shared<ExpressionActions>(std::move(schema_transform.value()));
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, schema_modifying_actions);
            });
        }

        /// On the schema-changed path the reader was given the file's full schema instead of
        /// `format_header`, so it yields whole top-level columns, while `format_header` and the
        /// filters built against it may name a tuple element as a flat column (`s.a`, see
        /// `filterTupleColumnsToRead`). Produce those elements from their parents right here:
        /// after the schema transform, so that the parents carry their current-schema names and
        /// types (also after `RENAME COLUMN` or a type promotion), and before the fallback
        /// `FilterTransform`s below, which take the same flat names as inputs. The inputs of the
        /// stripped filters are added explicitly because `requested_columns` is post-`PREWHERE`
        /// and omits the columns consumed by a filter only. The same read of the full schema
        /// also happens for a current-schema file with equality deletes, which gets no schema
        /// transform, so this does not belong to the transform itself.
        if (schema_changed)
        {
            Names names_to_extract;
            NameSet seen_names;
            auto add_name = [&](const String & column_name)
            {
                if (seen_names.insert(column_name).second)
                    names_to_extract.push_back(column_name);
            };
            for (const auto & column : read_from_format_info.requested_columns)
                add_name(column.getNameInStorage());
            auto add_filter_inputs = [&](const ActionsDAG & dag)
            {
                for (const auto & required : dag.getRequiredColumns())
                    add_name(required.name);
            };
            if (stripped_row_level_filter)
                add_filter_inputs(stripped_row_level_filter->actions);
            if (stripped_prewhere_info)
                add_filter_inputs(stripped_prewhere_info->prewhere_actions);

            auto extract_dag = createSubcolumnsExtractionActions(builder.getHeader(), names_to_extract, context_);
            if (!extract_dag.getNodes().empty())
            {
                auto extract_actions = std::make_shared<ExpressionActions>(std::move(extract_dag));
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<ExpressionTransform>(header, extract_actions);
                });
            }
        }

        /// The schema transform emits the columns of the lake only. A requested column that no schema has reads as a
        /// default, and the fallback filters below may need it.
        if (schema_changed)
        {
            NamesAndTypesList columns_with_synthesized;
            NameSet seen_names;
            bool has_synthesized_columns = false;
            /// `requested_columns` is post-`PREWHERE`, so it lacks the inputs of the stripped filters.
            NamesAndTypesList wanted_columns = read_from_format_info.requested_columns;
            auto add_filter_inputs = [&](const ActionsDAG & dag)
            {
                for (const auto & required : dag.getRequiredColumns())
                    wanted_columns.push_back(required);
            };
            if (stripped_row_level_filter)
                add_filter_inputs(stripped_row_level_filter->actions);
            if (stripped_prewhere_info)
                add_filter_inputs(stripped_prewhere_info->prewhere_actions);

            if (match_names_in_any_case && reads_file_under_own_names)
            {
                /// Two requested names can match one column.
                ActionsDAG aliases(builder.getHeader().getColumnsWithTypeAndName());
                for (const auto & wanted_column : wanted_columns)
                {
                    const auto name = wanted_column.getNameInStorage();
                    if (current_lake_header.has(name) || !current_lake_header.has(name, /*case_insensitive=*/ true))
                        continue;
                    auto column = current_lake_header.getByName(name, /*case_insensitive=*/ true);
                    aliases.getOutputs().push_back(&aliases.addAlias(aliases.findInOutputs(column.name), name));
                    column.name = name;
                    current_lake_header.insert(std::move(column));
                }
                auto alias_actions = std::make_shared<ExpressionActions>(std::move(aliases));
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<ExpressionTransform>(header, alias_actions);
                });
            }

            Block requested_header = builder.getHeader();
            bool has_columns_to_convert = false;
            for (const auto & wanted_column : wanted_columns)
            {
                /// Keyed by name in storage: several requested subcolumns can share one parent.
                auto name_in_storage = wanted_column.getNameInStorage();
                if (!seen_names.emplace(name_in_storage).second)
                    continue;
                /// A name that only the schema of the file has denotes a column of the file, not a missing one.
                const bool emitted = requested_header.has(name_in_storage);
                if (!emitted
                    && (tryGetColumnOrSubcolumnType(requested_header, name_in_storage)
                        || tryGetColumnOrSubcolumnType(initial_header, name_in_storage)))
                    continue;
                if (!emitted && !allowsMissingColumns(format_name, file_format_settings))
                    throw Exception(
                        ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", name_in_storage);
                columns_with_synthesized.emplace_back(name_in_storage, wanted_column.getTypeInStorage());
                if (!emitted)
                    has_synthesized_columns = true;
            }

            /// A type taken from the lake is left alone: an older file may hold the column as optional although the
            /// current schema requires it.
            for (const auto & wanted_column : wanted_columns)
            {
                const auto name_in_storage = wanted_column.getNameInStorage();
                const auto requested_type = wanted_column.getTypeInStorage();
                const auto lake_type = tryGetColumnOrSubcolumnType(current_lake_header, name_in_storage);
                if (!lake_type || lake_type->equals(*requested_type) || !requested_header.has(name_in_storage))
                    continue;
                auto & column = requested_header.getByName(name_in_storage);
                if (column.type->equals(*requested_type))
                    continue;
                column.type = requested_type;
                column.column = requested_type->createColumn();
                has_columns_to_convert = true;
            }

            if (has_columns_to_convert)
            {
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<ConvertToRequestedColumnsTransform>(
                        header,
                        std::make_shared<const Block>(requested_header),
                        format_name,
                        file_format_settings,
                        match_names_in_any_case);
                });
            }

            if (has_synthesized_columns)
            {
                for (const auto & column : requested_header)
                    if (seen_names.emplace(column.name).second)
                        columns_with_synthesized.emplace_back(column.name, column.type);

                auto synthesize_actions = std::make_shared<ExpressionActions>(addMissingDefaults(
                    requested_header,
                    columns_with_synthesized,
                    read_from_format_info.columns_description,
                    context_));
                builder.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<ExpressionTransform>(header, synthesize_actions);
                });
            }
        }

        /// Apply row-level security filter and `PREWHERE` as fallback `FilterTransform`s
        /// when the file format doesn't support `PREWHERE`. For mixed-format data lake
        /// tables (e.g. Iceberg with Parquet + ORC files), table-level `PREWHERE` support
        /// may not match the individual file's format. We strip `row_level_filter` and
        /// `prewhere_info` from `FormatFilterInfo` above and apply them here as post-read
        /// filters instead.
        ///
        /// These transforms run AFTER the schema_transform `ExpressionTransform` above so
        /// that the block they see uses query-side column names. The data lake schema
        /// transform handles Iceberg / Delta column renames, type evolution, and
        /// constant-default columns added by schema evolution; running the filters
        /// downstream of it means policy and `PREWHERE` expressions evaluate against
        /// the exact names produced by the query planner. (Running them upstream would
        /// fail with `NOT_FOUND_COLUMN_IN_BLOCK` in the schema-changed path because the
        /// reader emits file-side names, while filter expressions reference query-side
        /// names.)
        ///
        /// Order between the two filters matters: row-level filter first, `PREWHERE`
        /// second. This mirrors the canonical filter pipeline used everywhere else in
        /// the engine:
        ///   - `SourceStepWithFilter::applyPrewhereActions`
        ///   - `MergeTreeSelectProcessor::getPrewhereActions`
        ///   - `Parquet::Reader::initializePrewhere`
        /// `PREWHERE` actions drop their input columns from the block via `updateHeader`
        /// (the DAG outputs the synthetic filter column plus only what is needed
        /// downstream). If `PREWHERE` ran first, a row-policy expression that references
        /// the same input column (a common case: row policy on `c0`, query
        /// `SELECT c1 FROM t PREWHERE c0 > N`) could not be evaluated. Applying the
        /// row-level filter first preserves the input columns for the policy and then
        /// lets `PREWHERE` drop them as the planner intended.
        ///
        /// The query planner puts row policies into `row_level_filter` when
        /// `storage->supportsPrewhere()` (`PlannerJoinTree.cpp:1012`), but individual
        /// files in mixed-format tables may not support it at format level.
        /// `update_row_numbers_info = true`: safe here because every transform between the format
        /// reader (which attaches `ChunkInfoRowNumbers`) and these filters preserves or maintains it.
        if (stripped_row_level_filter)
        {
            /// The row-level filter keeps its input columns, see the comment for `ReadFromFormatInfo::prewhere_info`.
            /// The outputs are the filter column and all inputs. If the filter column is an input
            /// itself (e.g. `USING a`), it must not be removed.
            const auto & filter_node = stripped_row_level_filter->actions.findInOutputs(stripped_row_level_filter->column_name);
            auto row_level_dag = ActionsDAG::cloneSubDAG({&filter_node}, /*remove_aliases=*/ true);
            auto & row_level_outputs = row_level_dag.getOutputs();
            const auto * row_level_filter_node = row_level_outputs.front();
            row_level_outputs.clear();

            bool remove_row_level_filter_column = stripped_row_level_filter->do_remove_column;
            if (row_level_filter_node->type == ActionsDAG::ActionType::INPUT)
                remove_row_level_filter_column = false;
            else
                row_level_outputs.push_back(row_level_filter_node);

            row_level_outputs.insert(row_level_outputs.end(), row_level_dag.getInputs().begin(), row_level_dag.getInputs().end());

            auto row_level_actions = std::make_shared<ExpressionActions>(std::move(row_level_dag), ExpressionActionsSettings(context_));
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                    header, row_level_actions,
                    row_level_filter_node->result_name,
                    remove_row_level_filter_column,
                    /*on_totals=*/false, /*rows_filtered=*/nullptr, /*condition=*/std::nullopt,
                    /*update_row_numbers_info=*/true);
            });
        }

        if (stripped_prewhere_info)
        {
            /// Like the format reader, the fallback keeps the columns that the format header lists.
            auto prewhere_dag = stripped_prewhere_info->prewhere_actions.clone();
            auto & prewhere_outputs = prewhere_dag.getOutputs();
            for (const auto * input : prewhere_dag.getInputs())
            {
                if (read_from_format_info.format_header.has(input->result_name)
                    && std::ranges::find(prewhere_outputs, input) == prewhere_outputs.end())
                    prewhere_outputs.push_back(input);
            }

            auto prewhere_actions = std::make_shared<ExpressionActions>(std::move(prewhere_dag), ExpressionActionsSettings(context_));
            builder.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                    header, prewhere_actions,
                    stripped_prewhere_info->prewhere_column_name,
                    stripped_prewhere_info->remove_prewhere_column,
                    /*on_totals=*/false, /*rows_filtered=*/nullptr, /*condition=*/std::nullopt,
                    /*update_row_numbers_info=*/true);
            });
        }

        if (read_from_format_info.columns_description.hasDefaults())
        {
            auto hive_columns = HivePartitioningUtils::makePartitionColumnsForDefaults(
                read_from_format_info.hive_partition_columns_read_by_defaults,
                getUniqueStoragePathIdentifier(*configuration, *object_info, false), format_settings, context_);
            builder.addSimpleTransform(
                [&](const SharedHeader & header)
                {
                    return std::make_shared<AddingDefaultsTransform>(
                        header, read_from_format_info.columns_description, *input_format, context_,
                        read_from_format_info.hive_partition_columns_read_by_defaults, hive_columns);
                });
        }

        source = input_format;
    }

    /// Add ExtractColumnsTransform to extract requested columns/subcolumns
    /// from chunk read by IInputFormat.
    NamesAndTypesList columns_to_extract = read_from_format_info.requested_columns;
    for (const auto & column_name : row_lineage_columns)
        columns_to_extract.emplace_back(column_name, rowLineageColumnType());

    builder.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<ExtractColumnsTransform>(header, columns_to_extract);
    });

    auto pipeline = std::make_unique<QueryPipeline>(QueryPipelineBuilder::getPipeline(std::move(builder)));
    pipeline->disableProfileEventUpdate();
    auto current_reader = std::make_unique<PullingPipelineExecutor>(*pipeline);

    ProfileEvents::increment(ProfileEvents::EngineFileLikeReadFiles);

    ReaderHolder result(
        object_info, std::move(read_buf), std::move(source), std::move(pipeline), std::move(current_reader), num_rows_from_cache);
    result.use_top_k_query_condition_cache_key = use_top_k_query_condition_cache_key;
    result.skipped_row_groups_by_top_k_entry = skipped_row_groups_by_top_k_entry;
    return result;
}

std::future<StorageObjectStorageSource::ReaderHolder> StorageObjectStorageSource::createReaderAsync()
{
    return create_reader_scheduler([=, this]
    {
        SCOPE_EXIT({ is_creating_reader_ahead.store(false, std::memory_order_relaxed); });
        return createReader(/* prefetch_input_format */ true);
    }, Priority{});
}

ObjectMetadata getObjectMetadataForRead(const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool with_tags)
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageMetadataFetchedForRead);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ObjectStorageMetadataFetchMicroseconds);
    return object_storage.getObjectMetadata(object, with_tags);
}

std::optional<ObjectMetadata> tryGetObjectMetadataForRead(
    const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool with_tags)
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageMetadataFetchedForRead);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ObjectStorageMetadataFetchMicroseconds);
    return object_storage.tryGetObjectMetadata(object, with_tags);
}

bool authorizeObjectRead(const IObjectStorage & object_storage, const RelativePathWithMetadata & object, bool must_exist)
{
    if (object_storage.getType() != ObjectStorageType::GCS)
        return true;
    if (must_exist)
    {
        (void)getObjectMetadataForRead(object_storage, object, /*with_tags=*/ false);
        return true;
    }
    return tryGetObjectMetadataForRead(object_storage, object, /*with_tags=*/ false).has_value();
}

std::unique_ptr<ReadBufferFromFileBase> createReadBuffer(
    RelativePathWithMetadata & object_info,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context_,
    const LoggerPtr & log,
    const std::optional<ReadSettings> & read_settings,
    bool allow_page_cache,
    bool read_is_authorized)
{
    const auto & settings = context_->getSettingsRef();
    const auto & effective_read_settings = read_settings.has_value() ? read_settings.value() : context_->getReadSettings();

    /// The caches are keyed on the ETag of the current version of an object, so a read of another version bypasses them.
    const bool reads_explicit_object_version = readsExplicitObjectVersion(*object_storage);

    bool use_distributed_cache = false;
#if ENABLE_DISTRIBUTED_CACHE
    /// `auto` follows the decision for the other reads (the server setting `enable_read_through_distributed_cache`,
    /// overridden by `force_read_through_distributed_cache`), resolved into `read_through_distributed_cache`.
    /// Not for a fully qualified path (`s3://bucket/key`, a data file of a Delta Lake shallow clone): the object storage
    /// splits it into a bucket and a key, but the cache server would look it up as a key in the bucket of the connection.
    const auto & read_through_distributed_cache_setting = settings[Setting::table_engine_read_through_distributed_cache];
    if (!reads_explicit_object_version
        && !trySplitFullyQualifiedObjectPath(object_info.getPath())
        && read_through_distributed_cache_setting.valueOr(effective_read_settings.read_through_distributed_cache)
        && distributedCacheCanServe(*object_storage, /* requested_explicitly */ read_through_distributed_cache_setting.valueOrNullopt().has_value())
        && DistributedCache::Registry::instance().isReady(
            effective_read_settings.distributed_cache_settings.read_only_from_current_az)
        && DistributedCache::getConnectionInfo(*object_storage))
    {
        use_distributed_cache = true;
    }
#endif

    bool use_filesystem_cache = false;
    std::string filesystem_cache_name;
    if (!use_distributed_cache)
    {
        filesystem_cache_name = settings[Setting::filesystem_cache_name].value;
        /// The cache key includes the path and content token. For HDFS, enabling the filesystem cache
        /// requires immutable files whose paths are never reused; its `(mtime, size)` token is not strong.
        use_filesystem_cache = !reads_explicit_object_version
            && effective_read_settings.enable_filesystem_cache
            && !filesystem_cache_name.empty()
            && (object_storage->getType() == ObjectStorageType::Azure
                || object_storage->getType() == ObjectStorageType::S3
                || object_storage->getType() == ObjectStorageType::GCS
                || object_storage->getType() == ObjectStorageType::HDFS);
    }

    /// The page cache goes on top of the distributed cache as for `MergeTree` (with `use_page_cache_with_distributed_cache`),
    /// but not on top of the filesystem cache, which is local as well.
    bool use_page_cache = allow_page_cache && !reads_explicit_object_version && !use_filesystem_cache
        && effective_read_settings.page_cache_settings.cache && effective_read_settings.use_page_cache_for_object_storage
        && (!use_distributed_cache || effective_read_settings.use_page_cache_with_distributed_cache);

    if (use_page_cache && object_storage->getType() == ObjectStorageType::Web
        && webObjectHasSeveralURLs(object_info, assert_cast<const WebObjectStorage &>(*object_storage)))
    {
        LOG_DEBUG(log, "Cannot use page cache, the object can be read from several URLs (failover)");
        use_page_cache = false;
    }

    /// We need object metadata for a few use cases:
    /// 1. object size suggests whether we need to use prefetch
    /// 2. object etag suggests a cache key in case we use filesystem cache
    /// 3. object etag as a cache key for parquet metadata caching
    /// 4. object etag to detect a concurrent in-place overwrite during the read
    /// Whether the read is pinned to the generation of the object seen at listing time. Each backend
    /// that supports it has its own setting, because they are documented per backend and a user may
    /// want to opt out of the check for one store but not the other. The native GCS backend shares
    /// `s3_validate_etag_on_read` with S3: its etag is the object generation, and `GCSObjectStorage`
    /// pins every read request to it with `IfGenerationMatch`.
    bool validate_etag_on_read = false;
    if (object_storage->getType() == ObjectStorageType::S3 || object_storage->getType() == ObjectStorageType::GCS)
        validate_etag_on_read = settings[Setting::s3_validate_etag_on_read];
    else if (object_storage->getType() == ObjectStorageType::Azure)
        validate_etag_on_read = settings[Setting::azure_validate_etag_on_read];

    /// Whether the metadata comes from a `HEAD` request of this read, with its credentials.
    bool metadata_is_fetched_by_this_read = false;
    if (!object_info.metadata)
    {
        object_info.metadata = getObjectMetadataForRead(*object_storage, object_info, /*with_tags=*/ false);
        metadata_is_fetched_by_this_read = true;
    }
    else if (!object_info.metadata->is_fetched && !object_info.metadata->is_from_table_records
        && (validate_etag_on_read || (use_filesystem_cache && object_storage->getType() == ObjectStorageType::HDFS)))
    {
        /// Refresh the cluster function's skip_object_metadata placeholder to obtain its size + ETag for
        /// read-time validation (it carries no tags, so the with_tags=false HEAD drops nothing). A real fetch
        /// that merely lacks an ETag (e.g. GCS) has is_fetched=true and is left as-is - no extra HEAD.
        object_info.metadata = getObjectMetadataForRead(*object_storage, object_info, /*with_tags=*/ false);
        metadata_is_fetched_by_this_read = true;
    }

    /// A cache serves bytes without a request with this reader's credentials, so it needs an identity scoped to them.
    /// The immutable content id from the table records is such an identity for every cache, so a data file of
    /// Iceberg or Delta Lake is cached without a `HEAD` request.
    if (object_info.metadata->is_from_table_records
        && (use_filesystem_cache || use_page_cache || use_distributed_cache)
        && !object_info.metadata->getContentCacheToken())
    {
        object_info.metadata = getObjectMetadataForRead(*object_storage, object_info, /*with_tags=*/ false);
        metadata_is_fetched_by_this_read = true;
    }

    /// The page cache serves bytes without a request, and its key includes the identity of the credentials of the read
    /// where it is known. Otherwise, the read is authorized by a `HEAD` request with its own credentials, because the
    /// metadata from a listing proves only the permission to list the objects, not to read them.
    String page_cache_credentials_identity;
    if (use_page_cache && object_storage->getType() != ObjectStorageType::Web)
    {
        if (auto credentials_identity = getCredentialsIdentity(*object_storage))
        {
            page_cache_credentials_identity = std::move(*credentials_identity);
        }
        else if (!metadata_is_fetched_by_this_read && !read_is_authorized)
        {
            /// This `HEAD` only authorizes the read, so its result is discarded: the read stays pinned to the generation in
            /// the metadata it already has (the deferred pass of lazy materialization must read the generation the main
            /// pass has read), and the page cache key uses that generation too.
            (void)getObjectMetadataForRead(*object_storage, object_info, /*with_tags=*/ false);
        }
    }

    /// Whatever serves the data: the filesystem cache and the caches of the input formats (such as the Parquet footer and
    /// columns caches) can answer without a request of this reader. See `authorizeObjectRead`.
    if (!read_is_authorized && !metadata_is_fetched_by_this_read)
        authorizeObjectRead(*object_storage, object_info, /* must_exist */ true);

#if USE_HDFS
    /// HDFS status/listing checks traversal permissions, not permission to read the file. Open it before
    /// serving cached bytes, even when this read has fetched metadata, so a warm cache cannot bypass an ACL.
    if (use_filesystem_cache && object_storage->getType() == ObjectStorageType::HDFS)
        assert_cast<const HDFSObjectStorage &>(*object_storage).checkReadAccess(object_info.getPath());
#endif

    if (use_page_cache && !object_info.metadata->getContentCacheToken())
    {
        LOG_WARNING(log, "Cannot use page cache, etag is missing or not a strong content identifier");
        use_page_cache = false;
    }

    /// The page cache keeps the bytes under the ETag seen by this read, so the bytes must be checked to be of that
    /// generation of the object. Otherwise an object changed between the `HEAD` and the `GET` and then restored is
    /// served from the cache with the bytes of the other generation. An immutable content id needs no check.
    bool pin_read_to_etag_for_page_cache = false;
    if (use_page_cache && object_info.metadata->isEtagUsableAsCacheKey())
    {
        if (object_storage->getType() == ObjectStorageType::Web)
        {
            pin_read_to_etag_for_page_cache = true;
        }
        else if ((object_storage->getType() == ObjectStorageType::S3
                || object_storage->getType() == ObjectStorageType::Azure
                || object_storage->getType() == ObjectStorageType::GCS)
            && !validate_etag_on_read)
        {
            LOG_DEBUG(log, "Cannot use page cache, the read is not validated against the etag "
                "(`s3_validate_etag_on_read` or `azure_validate_etag_on_read` is disabled)");
            use_page_cache = false;
        }
    }

    if (use_distributed_cache && !object_info.metadata->getContentCacheToken())
    {
        LOG_DEBUG(log, "Cannot use distributed cache, etag is missing or not a strong content identifier");
        use_distributed_cache = false;
    }

    const auto & object_size = object_info.metadata->size_bytes;
    const bool is_size_known = object_info.metadata->is_size_known;

    /// when Content-Length is missing from HEAD, size is 0 but it is
    /// unreliable to use these features (file might exist and have contents)
    if (!is_size_known)
    {
        use_filesystem_cache = false;
        use_page_cache = false;
    }

    auto modified_read_settings = is_size_known
        ? effective_read_settings.adjustBufferSize(object_size)
        : effective_read_settings;
    /// FIXME: Changing this setting to default value breaks something around parquet reading
    modified_read_settings.remote_fs_settings.min_bytes_for_seek = modified_read_settings.remote_fs_settings.buffer_size;
    /// User's object may change, don't cache it.
    modified_read_settings.use_page_cache_for_disks_without_file_cache = false;
    modified_read_settings.filesystem_cache_settings.boundary_alignment = settings[Setting::filesystem_cache_boundary_alignment];

    // Create a read buffer that will prefetch the first ~1 MB of the file.
    // When reading lots of tiny files, this prefetching almost doubles the throughput.
    // For bigger files, parallel reading is more useful.
    // For formats with random access (Parquet), we need footer to understand what we should read.
    // So, it disabled for random access formats, if prefetch doesn't reach footer. (file size > 1MB)

    const size_t prefetch_size_limit = modified_read_settings.remote_fs_settings.random_access
        ? modified_read_settings.remote_fs_settings.buffer_size
        : 2 * context_->getSettingsRef()[Setting::max_download_buffer_size];
    const bool object_too_small = is_size_known && object_size <= prefetch_size_limit;
    const bool use_prefetch = object_too_small
        && modified_read_settings.remote_fs_settings.method == RemoteFSReadMethod::threadpool
        && modified_read_settings.remote_fs_settings.prefetch;

    /// FIXME: Use async buffer if use_cache,
    /// because CachedOnDiskReadBufferFromFile does not work as an independent buffer currently.
    bool use_async_buffer = use_prefetch || use_distributed_cache;

    /// Prefer bigger buffer size when filesystem cache is active.
    /// The pipeline configures buffer sizes BEFORE the cache stage is constructed,
    /// so we gate on `use_filesystem_cache` rather than a runtime `isCached()` check.
    /// This means the bigger buffer may be used even when the cache stage is later
    /// skipped (e.g. missing etag) — slightly wasteful but not incorrect.
    if (modified_read_settings.filesystem_cache_settings.prefer_bigger_buffer_size && use_filesystem_cache)
        modified_read_settings.remote_fs_settings.buffer_size = std::max<size_t>(
            modified_read_settings.remote_fs_settings.buffer_size,
            modified_read_settings.remote_fs_settings.large_buffer_size);

    /// Ensure the disk-level DC flag is consistent with the table-engine decision.
    /// `table_engine_read_through_distributed_cache` is a separate setting that enables DC
    /// for table engine reads. `readWithDistributedCache` checks `read_through_distributed_cache`
    /// (the disk-level flag) internally, so it must be set when the pipeline uses DC.
    if (use_distributed_cache)
        modified_read_settings.read_through_distributed_cache = true;

    ReadPipeline pipeline;

    /// `local_path` is the logical name used by `ReadPipeline::build` when passing the
    /// filename to `readWithDistributedCache` (it ends up in `getFileName()` and in
    /// `system.distributed_cache_log.filename`). Use the object path so the DC log
    /// shows a useful name rather than an empty string.
    /// The size is used by the object storage as the right bound of the read, so it must come from a
    /// real listing or HEAD, or from table records: the skip_object_metadata placeholder is default-constructed, and its
    /// `size_bytes == 0` would otherwise read every non-empty object as empty.
    const auto stored_object_size = is_size_known && (object_info.metadata->is_fetched || object_info.metadata->is_from_table_records)
        ? object_size
        : StoredObject::UnknownSize;
    StoredObject stored_object(object_info.getPath(), object_info.getPath(), stored_object_size, object_info.read_source_index);

    /// Pin the read to the object generation seen here (etag from the LIST/HEAD): a GET with a
    /// different ETag (or, for native GCS, a failed `IfGenerationMatch`) means an in-place overwrite,
    /// reported as S3_OBJECT_CHANGED_DURING_READ or AZURE_OBJECT_CHANGED_DURING_READ instead of torn
    /// cross-generation data.
    if ((validate_etag_on_read || pin_read_to_etag_for_page_cache) && object_info.metadata.has_value())
        stored_object.etag = object_info.metadata->etag;
    /// `ReadBufferFromS3` does not check the ETag of an explicit version, and the version `null` can be overwritten. The
    /// cache server does not check the ETag of its download from `Azure`, see `distributedCacheCanServe`.
    object_info.read_pinned_to_etag = !stored_object.etag.empty() && !reads_explicit_object_version
        && !(use_distributed_cache && object_storage->getType() == ObjectStorageType::Azure);
    /// The distributed cache keys on the content cache token whether or not this read validates the etag. The cache
    /// server also checks the etag of its own `GET` against the token if it is an etag, so it needs to know the kind.
    if (use_distributed_cache)
    {
        if (const auto content_token = object_info.metadata->getContentCacheToken())
        {
            stored_object.cache_token_hash = getCacheTokenHash(*content_token);
            stored_object.cache_token_kind = object_info.metadata->isEtagUsableAsCacheKey()
                ? StoredObject::CacheTokenKind::ETag
                : StoredObject::CacheTokenKind::ImmutableContentId;
        }
    }
    pipeline.setSource(object_storage, StoredObjects{stored_object}, modified_read_settings);

    /// Filesystem cache
    if (use_filesystem_cache)
    {
        chassert(object_info.metadata.has_value());
        auto content_token = object_info.metadata->getContentCacheToken();
        if (object_storage->getType() == ObjectStorageType::HDFS && !content_token
            && object_info.metadata->is_fetched && object_info.metadata->is_last_modified_known)
        {
            /// Only the filesystem cache opts into the HDFS immutability contract. Do not mark the weak
            /// `ETag` strong or expose this token to the page, Parquet metadata or distributed caches.
            content_token = fmt::format("hdfs-immutable:{}:{}",
                object_info.metadata->last_modified.epochTime(), object_info.metadata->size_bytes);
        }
        if (!content_token)
        {
            LOG_WARNING(log, "Cannot use filesystem cache, etag is missing or not a strong content identifier");
        }
        else
        {
            auto cache_key = getObjectStorageFileCacheKey(*object_storage, object_info.getPath(), *content_token);
            auto cache = FileCacheFactory::instance().get(filesystem_cache_name);

            pipeline.needFilesystemCache(
                cache,
                cache_key,
                FileCache::getCommonOrigin(),
                modified_read_settings.filesystem_cache_settings,
                context_->getFilesystemCacheLog());

            LOG_TRACE(
                log,
                "Using filesystem cache `{}` (path: {}, version: {}, hash: {})",
                filesystem_cache_name,
                object_info.getPath(),
                *content_token,
                cache_key.toString());
        }
    }

    /// No needGather() — StorageObjectStorageSource reads single objects directly
    /// (one logical file = one S3/Azure blob). Gather is only needed for DiskObjectStorage
    /// where metadata maps a logical path to multiple blobs.

    /// Distributed cache
    if (use_distributed_cache)
        pipeline.needDistributedCache(/* include_credentials_in_cache_key */ true, /* include_etag_in_cache_key */ true);

    /// Page cache
    if (use_page_cache)
    {
        pipeline.needMemoryCache(
            getPageCachePathForObjectStorage(object_info, object_storage, page_cache_credentials_identity),
            "etag:" + *object_info.metadata->getContentCacheToken(),
            modified_read_settings.page_cache_settings);
    }

    /// Async prefetch
    if (use_async_buffer)
    {
        auto & reader = context_->getThreadPoolReader(FilesystemReaderType::ASYNCHRONOUS_REMOTE_FS_READER);
        pipeline.needAsyncPrefetch(
            reader,
            context_->getAsyncReadCounters(),
            context_->getFilesystemReadPrefetchesLog());
    }

    LOG_TRACE(
        log, "Downloading object {} of size {} {} initial prefetch (pipeline: {})",
        object_info.getPath(), object_size, use_prefetch ? "with" : "without",
        pipeline.describe());

    /// Let the experimental ReaderExecutor reuse held source connections across sequential windows
    /// for direct object-storage reads (s3()/azureBlobStorage() and the object-storage engines),
    /// mirroring the wiring in DiskObjectStorage::prepareRead for the disk-based path.
    if (modified_read_settings.reader_executor.enabled && modified_read_settings.reader_executor.use_long_connections)
        pipeline.needLongConnectionLimit(context_->getLongConnectionLimit());

    auto impl = pipeline.build();

    /// For small objects prefetch the file ahead of consumption: when reading lots of tiny files
    /// this almost doubles throughput; bigger objects use parallel reading instead (`use_prefetch`
    /// already implies the object is small, see `object_too_small` above). This covers random-access
    /// formats (Parquet/ORC/Arrow) too: AsynchronousBoundedReadBuffer::readBigAt serves the requested
    /// range from the prefetched buffer when it is covered (the common case for a fully prefetched
    /// small file) and otherwise drops the prefetch and falls back to a positioned read.
    ///
    /// The prefetch is issued also when the read goes through the filesystem cache: the cache does
    /// no read-ahead of its own, and files read via object storage engines (e.g. fresh `S3Queue`
    /// files) are typically cache misses, so without the prefetch the first read of each small file
    /// is a synchronous, latency-bound round trip to object storage. The prefetch runs the cache
    /// miss (and the cache fill) in the background instead.
    if (use_prefetch && impl)
    {
        impl->setReadUntilEnd();
        impl->prefetch(DEFAULT_PREFETCH_PRIORITY);
    }

    return impl;
}

StorageObjectStorageSource::GlobIterator::GlobIterator(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    const ActionsDAG::Node * predicate,
    const NamesAndTypesList & virtual_columns_,
    const NamesAndTypesList & hive_columns_,
    ContextPtr context_,
    ObjectInfos * read_keys_,
    size_t list_object_keys_size,
    size_t list_object_parallelism,
    bool throw_on_zero_files_match_,
    bool skip_hidden_files_,
    bool with_tags,
    std::function<void(FileProgress)> file_progress_callback_,
    const std::optional<FormatSettings> & format_settings_)
    : WithContext(context_)
    , object_storage(object_storage_)
    , configuration(configuration_)
    , virtual_columns(virtual_columns_)
    , hive_columns(hive_columns_)
    , format_settings(format_settings_)
    , throw_on_zero_files_match(throw_on_zero_files_match_)
    , skip_hidden_files(skip_hidden_files_)
    , log(getLogger("GlobIterator"))
    , read_keys(read_keys_)
    , local_context(context_)
    , file_progress_callback(file_progress_callback_)
{
    const auto & reading_path = configuration->getPathForRead();
    if (reading_path.hasGlobs())
    {
        match_web_paths_only = configuration->getType() == ObjectStorageType::Web;
        const auto & key_with_globs = reading_path;
        const auto key_prefix = reading_path.cutGlobs(configuration->supportsPartialPathPrefix());

        hidden_check_prefix_size = getHiddenCheckOffset(key_with_globs.path);

        matcher = std::make_unique<re2::RE2>(makeRegexpPatternFromGlobs(key_with_globs.path));
        if (!matcher->ok())
        {
            throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP, "Cannot compile regex from glob ({}): {}", key_with_globs.path, matcher->error());
        }

        recursive = key_with_globs.path == "/**";

        /// Clamp the user-provided parallelism to a sane maximum before it sizes the listing thread pool
        /// (and the buffered-keys bound below): a huge value must not be able to grab the whole global
        /// thread pool for a single listing or overflow the bound.
        const size_t parallelism = std::min(list_object_parallelism, MAX_LIST_OBJECT_PARALLELISM);

        /// List the matching files in parallel by walking the "directory" tree (the common prefixes
        /// formed by the '/' delimiter), unless disabled or the path cannot be pruned per directory
        /// level and would degrade to one request per directory: legacy recursive wildcard `**` forms and
        /// '{...}' selectors spanning '/' (e.g. `root/{a/b,c/d}/*.csv`) both match across '/'.
        /// Endpoints that accept a delimited listing only from a '/'-aligned prefix (S3 Express /
        /// directory buckets) keep the parallel walk by starting it one '/' boundary earlier; see
        /// `chooseDelimitedListingStartPrefix`.
        std::optional<std::string> listing_start_prefix;

        /// The request path treats `list_object_keys_size = 0` as "use the storage-configured
        /// default page size", so resolve the zero the same way before it sizes the buffered-key
        /// cap below: deriving the cap from the raw zero would collapse it to a single key while
        /// every listed page still carries a full default-sized batch, blocking the workers on the
        /// count budget and serializing the parallel listing.
        /// Clamp it as well (see `MAX_LIST_OBJECT_KEYS_SIZE`) so the caps derived from it cannot overflow.
        const size_t page_size = std::min(
            list_object_keys_size ? list_object_keys_size : object_storage->getListObjectsDefaultPageSize(),
            MAX_LIST_OBJECT_KEYS_SIZE);

        if (parallelism > 1
            && !globPathHasRecursiveWildcard(key_with_globs.path)
            && !globSelectorSpansPathComponents(key_with_globs.path))
        {
            listing_start_prefix = chooseDelimitedListingStartPrefix(
                key_with_globs.path,
                key_prefix,
                [&](const std::string & prefix) { return object_storage->supportsDelimitedListingFromPrefix(prefix); },
                /// Invoked (once) only when the walk would start from a prefix wider than `key_prefix`:
                /// samples every entry on the first delimited page of the widened level. Entries outside
                /// the fixed prefix's region would force the widened walk to fetch pages the serial
                /// listing never needs. Tags-free — only the paths matter here. On a storage that lists keys
                /// in no particular order the first page is an arbitrary one, so there the check is only a
                /// cost heuristic; the walk returns the same keys either way.
                [&](const std::string & widened_prefix)
                {
                    auto page = object_storage->listObjectsSingleLevel(
                        widened_prefix, "/", page_size, /* with_tags */ false, /* start_after */ {}, /* continuation_token */ {});
                    std::vector<std::string> keys;
                    keys.reserve(page.objects.size() + page.common_prefixes.size());
                    for (const auto & object : page.objects)
                        keys.push_back(object->getPath());
                    keys.insert(keys.end(), page.common_prefixes.begin(), page.common_prefixes.end());
                    return keys;
                });
        }

        if (listing_start_prefix.has_value())
        {
            LOG_DEBUG(
                log,
                "Listing {} in parallel with {} threads, starting from the prefix {}",
                key_with_globs.path,
                parallelism,
                *listing_start_prefix);

            /// A walk started from a prefix wider than the glob's fixed prefix (directory buckets, see
            /// `chooseDelimitedListingStartPrefix`) is cut off at the end of the fixed prefix's key
            /// region, so loose objects of the widened level sorting after every possibly-matching key —
            /// which the sampled first page cannot rule out — are not paged through. The bound is the
            /// least key already outside that region, and the iterator treats it as exclusive, so even a
            /// loose object named exactly like it is neither emitted nor paginated towards.
            /// A storage that lists keys in no particular order (S3 Express / directory buckets) cannot stop
            /// at a bound — a later page may still hold matching keys — so its widened walk pages through the
            /// whole widened level; the per-key match still filters the loose objects out.
            const bool listing_is_ordered = object_storage->listsKeysInLexicographicOrder();
            std::string root_range_end;
            if (listing_is_ordered && *listing_start_prefix != key_prefix)
                if (auto bound = leastKeyAfterPrefixRegion(key_prefix))
                    root_range_end = std::move(*bound);

            /// The serial listing requests only the fixed prefix of the glob, without a delimiter, and passes
            /// the page size to the storage as it is set (zero stands for the default of the storage), while
            /// `page_size`, which the budgets of the walk are derived from, is capped.
            const size_t serial_max_keys = list_object_keys_size;
            const size_t serial_page_size = list_object_keys_size ? list_object_keys_size : object_storage->getListObjectsDefaultPageSize();

            /// A failure of a request that the serial listing would not send (e.g. under a bucket policy that
            /// allows listing only that exact prefix, only without a delimiter, or only with a certain
            /// `max-keys`) is specific to the parallel listing. The error is not worked around, but it says so.
            auto add_note_about_serial_listing = [fixed_prefix = key_prefix, serial_page_size, parallelism]
                (Exception & e, const std::string & prefix, const std::string & delimiter, size_t max_keys)
            {
                if (prefix == fixed_prefix && delimiter.empty() && max_keys == serial_page_size)
                    return;
                e.addMessage(
                    "(the parallel listing requests the prefix '{}' {}, {} keys per page, "
                    "while the serial listing requests only the prefix '{}' without a delimiter, {} keys per page: "
                    "to use the serial listing, set s3_list_object_parallelism = 1 instead of {})",
                    prefix,
                    delimiter.empty() ? "without a delimiter" : fmt::format("with the delimiter '{}'", delimiter),
                    max_keys,
                    fixed_prefix,
                    serial_page_size,
                    parallelism);
            };

            /// Capture the object storage by shared_ptr so it outlives the iterator's worker threads.
            auto list_level = [storage = object_storage, page_size, serial_max_keys, serial_page_size, with_tags,
                               fixed_prefix = key_prefix, add_note_about_serial_listing]
                (const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & continuation_token)
            {
                /// A recursive page of the fixed prefix that does not start after a key is a request of the
                /// serial listing: one of the pages that the listing starts with, or one that goes on from
                /// them by a continuation token. It is sent exactly as the serial listing sends it, with the
                /// page size as it is set, so that it is allowed wherever the serial listing is.
                const bool is_serial_request = prefix == fixed_prefix && delimiter.empty() && start_after.empty();
                try
                {
                    return storage->listObjectsSingleLevel(
                        prefix, delimiter, is_serial_request ? serial_max_keys : page_size, with_tags, start_after, continuation_token);
                }
                catch (Exception & e)
                {
                    add_note_about_serial_listing(e, prefix, delimiter, is_serial_request ? serial_page_size : page_size);
                    throw;
                }
            };

            /// The flat keyspace-split probe only checks whether any key exists past a boundary, so it lists a
            /// single key and never fetches tags: without this, enabling `s3_list_object_parallelism` on a
            /// `_tags` scan would eagerly `GetObjectTagging` for every object of a probe page it then discards.
            auto probe_level = [storage = object_storage, add_note_about_serial_listing]
                (const std::string & prefix, const std::string & delimiter, const std::string & start_after, const std::string & continuation_token)
            {
                try
                {
                    return storage->listObjectsSingleLevel(prefix, delimiter, /* max_keys */ 1, /* with_tags */ false, start_after, continuation_token);
                }
                catch (Exception & e)
                {
                    add_note_about_serial_listing(e, prefix, delimiter, /* max_keys */ 1);
                    throw;
                }
            };

            /// Make the parallel listing observe query cancellation: it waits on its own condition
            /// variables, which a `KILL` or a timeout does not notify, so give it a way to throw the
            /// proper exception instead of hanging (the parallel listing runs synchronously on the
            /// query's main thread, e.g. inside `getPathSample`).
            std::function<void()> check_cancellation;
            if (auto query_status = local_context->getProcessListElementSafe())
                check_cancellation = [query_status] { query_status->throwIfKilled(); };

            /// The count cap below scales with the user-set parallelism and page size, so on its own it
            /// would admit millions of buffered keys at extreme settings; the iterator's built-in
            /// buffered-object byte budget (`DEFAULT_MAX_BUFFERED_OBJECT_BYTES`) bounds the buffered-key
            /// memory independently of these settings. Every listing reserves an a-priori upper bound of a
            /// page against that budget, so pages bigger than the ones listed before them (longer keys, or
            /// more tags) cannot overshoot it once per concurrent listing.
            const size_t max_page_bytes_bound = ObjectStorageParallelListingIterator::pageBytesUpperBound(
                page_size, object_storage->getListedObjectPayloadBytesUpperBound(with_tags));
            const bool walk_starts_from_fixed_prefix = *listing_start_prefix == key_prefix;
            object_storage_iterator = std::make_shared<ObjectStorageParallelListingIterator>(
                *listing_start_prefix,
                parallelism,
                /* max_buffered_keys */ page_size * parallelism * 2,
                std::move(list_level),
                std::move(probe_level),
                makeShouldDescendPredicate(key_with_globs.path),
                /* allow_keyspace_split */ object_storage->supportsListingKeyspaceSplit(),
                std::move(check_cancellation),
                ObjectStorageParallelListingIterator::DEFAULT_MAX_PENDING_RANGE_BYTES,
                ObjectStorageParallelListingIterator::DEFAULT_MAX_BUFFERED_OBJECT_BYTES,
                /* allow_start_after */ object_storage->supportsStartAfterListing(),
                std::move(root_range_end),
                /// A trailing-slash glob (`root/*/`) matches directory markers, and the walk descends one
                /// level into every matching directory only to surface its marker. Tell the iterator so
                /// that such a range stops after its first page instead of paginating (and splitting) the
                /// whole subtree to prove a marker is absent. On an unordered storage the marker need not be
                /// on the first page, so every page of such a directory is listed (its sub-"directories" are still pruned).
                listing_is_ordered ? makeIsMarkerOnlyPrefixPredicate(key_with_globs.path) : std::function<bool(const std::string &)>{},
                max_page_bytes_bound,
                listing_is_ordered,
                /// A range of sparse, unpruned sub-"directories" is listed recursively rather than with one
                /// request per sub-"directory". Not for a `_tags` scan: it fetches the tags of every listed
                /// object, including those under sub-"directories" the glob does not match.
                /* allow_recursive_listing */ !with_tags,
                /// Start as the serial listing does, with the first pages of the glob's fixed prefix. A
                /// listing that ends within them is then the same as the serial one: the same requests, no
                /// request with a delimiter or for a sub-"directory" (which a bucket policy can refuse while
                /// allowing the serial listing), and the keys in the order the storage returns them.
                /// Otherwise these pages are the beginning of the listing, and the walk lists only the keys
                /// after them. Not for a walk that starts from a prefix wider than the fixed one: the serial
                /// listing does not list that prefix.
                /* start_as_serial_listing */ walk_starts_from_fixed_prefix);
        }
        else if (object_storage->supportsIterationWithDirectoryFilter()
            && !globPathHasRecursiveWildcard(key_with_globs.path)
            && !globSelectorSpansPathComponents(key_with_globs.path))
        {
            /// A storage with real directories walks the directory tree, and it skips the directories
            /// where nothing matches the glob. It is possible if the glob can be checked per path component.
            object_storage_iterator = object_storage->iterateWithDirectoryFilter(key_prefix, makeShouldDescendPredicate(key_with_globs.path));
        }
        else
        {
            object_storage_iterator = object_storage->iterate(key_prefix, list_object_keys_size, with_tags, std::nullopt);
        }
        if (auto filter_dag = VirtualColumnUtils::createPathAndFileFilterDAG(predicate, virtual_columns, getContext(), hive_columns))
        {
            VirtualColumnUtils::buildSetsForDAG(*filter_dag, getContext());
            filter_expr = std::make_shared<ExpressionActions>(std::move(*filter_dag), ExpressionActionsSettings(getContext()));
        }
    }
    else
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Using glob iterator with path without globs is not allowed (used path: {})",
            reading_path.path);
    }
}

size_t StorageObjectStorageSource::GlobIterator::estimatedKeysCount()
{
    if (object_infos.empty() && !is_finished && object_storage_iterator->isValid())
    {
        /// 1000 files were listed, and we cannot make any estimation of _how many more_ there are (because we list bucket lazily);
        /// If there are more objects in the bucket, limiting the number of streams is the last thing we may want to do
        /// as it would lead to serious slow down of the execution, since objects are going
        /// to be fetched sequentially rather than in-parallel with up to <max_threads> times.
        return std::numeric_limits<size_t>::max();
    }
    return object_infos.size();
}

ObjectInfoPtr StorageObjectStorageSource::GlobIterator::next(size_t processor)
{
    std::lock_guard lock(next_mutex);
    auto object_info = nextUnlocked(processor);
    if (first_iteration && !object_info && throw_on_zero_files_match)
    {
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
                        "Can not match any files with path {}",
                        configuration->getPathForRead().path);
    }
    first_iteration = false;
    return object_info;
}

ObjectInfoPtr StorageObjectStorageSource::GlobIterator::nextUnlocked(size_t /* processor */)
{
    bool current_batch_processed = object_infos.empty() || index >= object_infos.size();
    if (is_finished && current_batch_processed)
        return {};

    if (current_batch_processed)
    {
        ObjectInfos new_batch;


        while (new_batch.empty())
        {
            auto result = object_storage_iterator->getCurrentBatchAndScheduleNext();
            if (!result.has_value())
            {
                is_finished = true;
                LOG_DEBUG(log, "Listing finished: total_listed={}, glob_filtered={}, hidden_filtered={}, predicate_filtered={}",
                    total_listed, total_glob_filtered, total_hidden_filtered, total_predicate_filtered);
                return {};
            }

            std::transform(
                result->begin(),
                result->end(),
                std::back_inserter(new_batch),
                [&](const std::shared_ptr<RelativePathWithMetadata> & object) { return std::make_shared<ObjectInfo>(*object); });

            size_t listed_in_batch = 0;
            size_t glob_matched_in_batch = 0;
            size_t after_hidden = 0;
            size_t after_filter = 0;

            listed_in_batch = new_batch.size();

            for (auto it = new_batch.begin(); it != new_batch.end();)
            {
                const auto path_for_matching = match_web_paths_only
                    ? getPathComponentForGlobMatching((*it)->relative_path_with_metadata.getPathForGlobMatching())
                    : (*it)->getPath();
                if (!recursive && !re2::RE2::FullMatch(path_for_matching, *matcher))
                    it = new_batch.erase(it);
                else
                    ++it;
            }

            glob_matched_in_batch = new_batch.size();

            if (skip_hidden_files)
            {
                std::erase_if(
                    new_batch,
                    [&](const auto & object_info) { return pathHasHiddenSegment(object_info->getPath(), hidden_check_prefix_size); });
            }

            after_hidden = new_batch.size();

            if (filter_expr)
            {
                /// The filter must see the same `_path` and `_file` values that rows later expose
                /// (`getUniqueStoragePathIdentifier` with `include_connection_info = false` and `getFileName`),
                /// otherwise a predicate written against the visible values could drop a file before it is read.
                /// For web paths the two diverge: `_path` keeps the URL query/fragment while `_file` strips it,
                /// so the file names are passed to the filter separately instead of being derived from the path.
                std::vector<String> paths;
                std::vector<String> file_names;
                paths.reserve(new_batch.size());
                if (match_web_paths_only)
                    file_names.reserve(new_batch.size());
                for (const auto & object_info : new_batch)
                {
                    paths.push_back(getUniqueStoragePathIdentifier(*configuration, *object_info, false));
                    if (match_web_paths_only)
                        file_names.push_back(object_info->getFileName());
                }

                VirtualColumnUtils::filterSourcesByIndexes(
                    new_batch,
                    VirtualColumnUtils::getFilterByPathAndFileIndexes(
                        paths, filter_expr, virtual_columns, hive_columns, local_context,
                        format_settings,
                        match_web_paths_only ? &file_names : nullptr));
            }

            after_filter = new_batch.size();

            auto glob_filtered_out = listed_in_batch - glob_matched_in_batch;
            auto hidden_filtered_out = glob_matched_in_batch - after_hidden;
            auto predicate_filtered_out = after_hidden - after_filter;

            LOG_TRACE(log, "Listed batch: listed={}, glob filtered={}, hidden filtered={}, predicate filtered={}",
                listed_in_batch, glob_filtered_out, hidden_filtered_out, predicate_filtered_out);

            total_listed += listed_in_batch;
            total_glob_filtered += glob_filtered_out;
            total_hidden_filtered += hidden_filtered_out;
            total_predicate_filtered += predicate_filtered_out;

            if (emit_profile_events)
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageListedObjects, listed_in_batch);
                ProfileEvents::increment(ProfileEvents::ObjectStorageGlobFilteredObjects, glob_filtered_out);
                ProfileEvents::increment(ProfileEvents::ObjectStorageHiddenFilteredObjects, hidden_filtered_out);
                ProfileEvents::increment(ProfileEvents::ObjectStoragePredicateFilteredObjects, predicate_filtered_out);
            }
        }

        index = 0;

        if (read_keys)
            read_keys->insert(read_keys->end(), new_batch.begin(), new_batch.end());

        object_infos = std::move(new_batch);

        if (file_progress_callback)
        {
            for (const auto & object_info : object_infos)
            {
                if (const auto metadata = object_info->getObjectMetadata())
                    file_progress_callback(FileProgress(0, metadata->size_bytes));
            }
        }
    }

    if (index >= object_infos.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Index out of bound for blob metadata. Index: {}, size: {}",
            index, object_infos.size());
    }

    const size_t old_index = index;
    ++index;
    return object_infos[old_index];
}

StorageObjectStorageSource::KeysIterator::KeysIterator(
    const Strings & keys_,
    ObjectStoragePtr object_storage_,
    const NamesAndTypesList & virtual_columns_,
    ObjectInfos * read_keys_,
    bool ignore_non_existent_files_,
    bool skip_object_metadata_,
    bool with_tags_,
    std::function<void(FileProgress)> file_progress_callback_,
    ExpressionActionsPtr deferred_filter_actions_,
    NamesAndTypesList hive_columns_,
    String object_namespace_,
    ContextPtr context_,
    String archive_member_path_,
    std::optional<FormatSettings> format_settings_)
    : object_storage(object_storage_)
    , virtual_columns(virtual_columns_)
    , file_progress_callback(file_progress_callback_)
    , keys(keys_)
    , ignore_non_existent_files(ignore_non_existent_files_)
    , skip_object_metadata(skip_object_metadata_)
    , with_tags(with_tags_)
    , deferred_filter_actions(std::move(deferred_filter_actions_))
    , hive_columns(std::move(hive_columns_))
    , format_settings(std::move(format_settings_))
    , object_namespace(std::move(object_namespace_))
    , context(std::move(context_))
    , archive_member_path(std::move(archive_member_path_))
{
    if (read_keys_)
    {
        /// TODO: should we add metadata if we anyway fetch it if file_progress_callback is passed?
        for (auto && key : keys)
        {
            auto object_info = std::make_shared<ObjectInfo>(key);
            read_keys_->emplace_back(object_info);
        }
    }
}

ObjectInfoPtr StorageObjectStorageSource::KeysIterator::next(size_t /* processor */)
{
    while (true)
    {
        size_t current_index = index.fetch_add(1, std::memory_order_relaxed);
        if (current_index >= keys.size())
            return nullptr;

        auto key = keys[current_index];

        /// The filter could not be applied when the iterator was created, because a set in it was not
        /// ready yet (see `createFileIterator`); it is ready now, when the pipeline runs. Filter before
        /// fetching the metadata: probing a filtered-out nonexistent key would throw FILE_DOESNT_EXIST.
        if (deferred_filter_actions)
        {
            std::vector<String> filtered_keys({key});
            std::vector<String> filter_paths({joinPathUnderPrefix(object_namespace, key)});
            if (!archive_member_path.empty())
                filter_paths.front() += fmt::format("::{}", archive_member_path);
            std::vector<String> archive_member_names;
            if (!archive_member_path.empty())
                archive_member_names.push_back(archive_member_path);
            VirtualColumnUtils::filterSourcesByIndexes(
                filtered_keys,
                VirtualColumnUtils::getFilterByPathAndFileIndexes(
                    filter_paths, deferred_filter_actions, virtual_columns, hive_columns, context,
                    format_settings,
                    archive_member_path.empty() ? nullptr : &archive_member_names));
            if (filtered_keys.empty())
            {
                if (emit_profile_events)
                    ProfileEvents::increment(ProfileEvents::ObjectStoragePredicateFilteredObjects);
                continue;
            }
        }

        ObjectMetadata object_metadata{};
        if (!skip_object_metadata)
        {
            if (ignore_non_existent_files)
            {
                auto metadata = tryGetObjectMetadataForRead(*object_storage, RelativePathWithMetadata(key), with_tags);
                if (!metadata)
                    continue;
                object_metadata = *metadata;
            }
            else
                object_metadata = getObjectMetadataForRead(*object_storage, RelativePathWithMetadata(key), with_tags);
        }
        else
        {
            object_metadata.is_fetched = false;
        }

        if (file_progress_callback)
            file_progress_callback(FileProgress(0, object_metadata.size_bytes));

        if (emit_profile_events)
            ProfileEvents::increment(ProfileEvents::ObjectStorageListedObjects);

        return std::make_shared<ObjectInfo>(RelativePathWithMetadata(key, object_metadata));
    }
}

StorageObjectStorageSource::ReaderHolder::ReaderHolder(
    ObjectInfoPtr object_info_,
    std::unique_ptr<ReadBuffer> read_buf_,
    std::shared_ptr<ISource> source_,
    std::unique_ptr<QueryPipeline> pipeline_,
    std::unique_ptr<PullingPipelineExecutor> reader_,
    std::optional<size_t> num_rows_from_cache_)
    : object_info(std::move(object_info_))
    , read_buf(std::move(read_buf_))
    , source(std::move(source_))
    , pipeline(std::move(pipeline_))
    , reader(std::move(reader_))
    , num_rows_from_cache(num_rows_from_cache_)
{
}

StorageObjectStorageSource::ReaderHolder::ReaderHolder(
    ObjectInfoPtr object_info_, InputFormatPtr input_format_, NamesAndTypesList columns_to_extract_)
    : object_info(std::move(object_info_))
    , source(std::move(input_format_))
    , columns_to_extract(std::move(columns_to_extract_))
{
}

StorageObjectStorageSource::ReaderHolder &
StorageObjectStorageSource::ReaderHolder::operator=(ReaderHolder && other) noexcept
{
    /// The order of destruction is important.
    /// reader uses pipeline, pipeline uses read_buf.
    reader = std::move(other.reader);
    pipeline = std::move(other.pipeline);
    source = std::move(other.source);
    read_buf = std::move(other.read_buf);
    object_info = std::move(other.object_info);
    columns_to_extract = std::move(other.columns_to_extract);
    use_top_k_query_condition_cache_key = other.use_top_k_query_condition_cache_key;
    skipped_row_groups_by_top_k_entry = other.skipped_row_groups_by_top_k_entry;
    num_rows_from_cache = other.num_rows_from_cache;
    return *this;
}

std::optional<size_t> StorageObjectStorageSource::ReaderHolder::getApproxTotalRowsToRead() const
{
    if (const auto * input_format = getInputFormat())
        return input_format->getApproxTotalRowsToRead();
    return num_rows_from_cache;
}

bool StorageObjectStorageSource::ReaderHolder::pull(Chunk & chunk)
{
    if (reader)
        return reader->pull(chunk);
    auto & input_format = static_cast<IInputFormat &>(*source);
    chunk = input_format.read();
    if (!chunk)
        return false;
    ExtractColumnsTransform::transformChunk(input_format.getPort().getHeader(), columns_to_extract, chunk);
    return true;
}

void StorageObjectStorageSource::ReaderHolder::cancel()
{
    if (reader)
        reader->cancel();
}

StorageObjectStorageSource::ReadTaskIterator::ReadTaskIterator(
    const ClusterFunctionReadTaskCallback & callback_,
    size_t max_threads_count,
    bool is_archive_,
    ObjectStoragePtr object_storage_,
    ContextPtr context_,
    bool list_archive_only_)
    : WithContext(context_)
    , callback(callback_)
    , is_archive(is_archive_)
    , list_archive_only(list_archive_only_)
    , object_storage(object_storage_)
{
    ThreadPool pool(
        CurrentMetrics::StorageObjectStorageThreads,
        CurrentMetrics::StorageObjectStorageThreadsActive,
        CurrentMetrics::StorageObjectStorageThreadsScheduled, max_threads_count);

    auto pool_scheduler = threadPoolCallbackRunnerUnsafe<ObjectInfoPtr>(pool, ThreadName::READ_TASK_ITERATOR);

    std::vector<std::future<ObjectInfoPtr>> objects;
    objects.reserve(max_threads_count);
    for (size_t i = 0; i < max_threads_count; ++i)
        objects.push_back(pool_scheduler([this]() -> ObjectInfoPtr
        {
            auto task = callback();
            if (!task || task->isEmpty())
                return nullptr;
            return task->getObjectInfo();
        }, Priority{}));

    pool.wait();
    buffer.reserve(max_threads_count);
    for (auto & object_future : objects)
    {
        auto object = object_future.get();
        if (object)
            buffer.push_back(object);
    }
}

/// Whether the metadata of an archive must be fetched before opening it: it is absent, or it is the placeholder that
/// `KeysIterator` returns with `skip_object_metadata` (e.g. for `s3Cluster` with `{a,b}`), whose size of 0 is not the
/// real size of the archive.
static bool needsArchiveMetadata(const ObjectInfoPtr & object_info)
{
    const auto & metadata = object_info->getObjectMetadata();
    return !metadata || !metadata->is_fetched;
}

static size_t getKnownArchiveSize(const ObjectInfoPtr & object_info)
{
    const auto object_metadata = object_info->getObjectMetadata();
    if (!object_metadata->is_size_known)
        throw Exception(
            ErrorCodes::CANNOT_UNPACK_ARCHIVE,
            "Cannot read archive {} because its size is unknown",
            object_info->getPath());

    return object_metadata->size_bytes;
}

/// An `ObjectInfoInArchive` holds its archive reader and can outlive the iterator that made it (lazy
/// materialization reads it again), so the read function must not refer to the iterator.
static IArchiveReader::ReadArchiveFunction makeArchiveReadFunction(
    const RelativePathWithMetadata & archive_object_,
    ObjectStoragePtr object_storage_,
    ContextWeakPtr context_,
    LoggerPtr log_,
    bool list_archive_only)
{
    return [archive_object = archive_object_,
            object_storage = std::move(object_storage_),
            context_holder = WithContext(std::move(context_)),
            log = std::move(log_),
            list_archive_only]
    {
        /// A copy, because `createReadBuffer` writes to its object, and several threads open the streams of one archive.
        auto object = archive_object;
        const auto context = context_holder.getContext();
        auto read_settings = context->getReadSettings();
        /// `ZipArchiveReader` seeks to the central directory at the end. Prefetch from the start only
        /// if it covers the whole archive and we will also read the contents of its entries.
        if (hasSupportedZipExtension(object.getPath()))
        {
            read_settings.remote_fs_settings.random_access = true;
            if (list_archive_only)
                read_settings.remote_fs_settings.prefetch = false;
        }
        return createReadBuffer(object, object_storage, context, log, read_settings);
    };
}

/// Returns the enumerator at entry `position` of the archive, which must be named `name`.
static std::unique_ptr<IArchiveReader::FileEnumerator> locateArchiveEntry(
    IArchiveReader & archive_reader, const std::string & name, size_t position)
{
    auto file_enumerator = archive_reader.firstFile();
    for (size_t i = 0; file_enumerator && i < position; ++i)
    {
        if (!file_enumerator->nextFile())
            file_enumerator.reset();
    }

    if (!file_enumerator || file_enumerator->getFileName() != name)
        throw Exception(
            ErrorCodes::CANNOT_UNPACK_ARCHIVE,
            "Couldn't unpack archive {}: file {} was not found in archive at position {}",
            archive_reader.getPath(),
            quoteString(name),
            position);

    return file_enumerator;
}

ObjectInfoPtr StorageObjectStorageSource::ReadTaskIterator::next(size_t)
{
    size_t current_index = index.fetch_add(1, std::memory_order_relaxed);

    ObjectInfoPtr object_info;
    if (current_index >= buffer.size())
    {
        auto task = callback();

        if (auto query_status = getContext()->getProcessListElement())
            query_status->checkTimeLimit();

        if (!task || task->isEmpty())
            return nullptr;
        object_info = task->getObjectInfo();
    }
    else
    {
        object_info =  buffer[current_index];
    }

    /// Log the same identifier the initiator uses in `StorageObjectStorageStableTaskDistributor`,
    /// so that tasks sharing one path (different file buckets or read sources) can be told apart.
    LOG_TRACE(log, "Received task {}", object_info->getIdentifier());

    if (!is_archive)
        return object_info;

    const auto path = object_info->getPath();
    auto [path_to_archive, path_in_archive] = getURIAndArchivePattern(path);
    if (!path_in_archive.has_value())
    {
        /// `ObjectInfoInArchive::getPath` gives `<archive>::` for an archive entry without a name.
        if (!path.ends_with("::"))
            return object_info;
        path_to_archive = path.substr(0, path.size() - 2);
        path_in_archive.emplace();
    }

    return createObjectInfoInArchive(
        path_to_archive,
        path_in_archive.value(),
        object_info->relative_path_with_metadata.read_source_index,
        object_info->archive_entry_index,
        object_info->getFileSizeHint());
}

ObjectInfoPtr StorageObjectStorageSource::ReadTaskIterator::createObjectInfoInArchive(
    const std::string & path_to_archive,
    const std::string & path_in_archive,
    std::optional<size_t> read_source_index,
    std::optional<size_t> archive_entry_index,
    std::optional<size_t> listed_archive_size)
{
    auto archive_object = std::make_shared<ObjectInfo>(RelativePathWithMetadata{path_to_archive, std::optional<ObjectMetadata>{}});
    archive_object->relative_path_with_metadata.read_source_index = read_source_index;
    if (!archive_object->getObjectMetadata())
        archive_object->setObjectMetadata(getObjectMetadataForRead(*object_storage, archive_object->relative_path_with_metadata, /*with_tags=*/ false));

    /// The archive of `sftpCluster` is read up to the size that the listing on the initiator has given, as `sftp` reads it,
    /// even if the file has changed since (see `StorageObjectStorageCluster::getTaskIteratorExtension`).
    if (object_storage->getType() == ObjectStorageType::SFTP && listed_archive_size)
    {
        auto metadata = *archive_object->getObjectMetadata();
        metadata.size_bytes = *listed_archive_size;
        metadata.is_size_known = true;
        archive_object->setObjectMetadata(metadata);
    }

    std::shared_ptr<IArchiveReader> archive_reader;
    {
        const auto archive_reader_key = archive_object->getIdentifier();
        std::lock_guard lock(archive_readers_mutex);
        if (auto it = archive_readers.find(archive_reader_key); it != archive_readers.end())
        {
            archive_reader = it->second;
        }
        else
        {
            const auto archive_size = getKnownArchiveSize(archive_object);
            archive_reader = DB::createArchiveReader(
                path_to_archive,
                makeArchiveReadFunction(archive_object->relative_path_with_metadata, object_storage, context, log, list_archive_only),
                archive_size);

            archive_readers.emplace(archive_reader_key, archive_reader);
        }
    }

    auto file_info = archive_entry_index
        ? IArchiveReader::FileInfo(locateArchiveEntry(*archive_reader, path_in_archive, *archive_entry_index)->getFileInfo())
        : archive_reader->getFileInfo(path_in_archive);

    return std::make_shared<ArchiveIterator::ObjectInfoInArchive>(
        archive_object, path_in_archive, archive_reader, std::move(file_info), archive_entry_index);
}

static IArchiveReader::NameFilter createArchivePathFilter(const std::string & archive_pattern)
{
    auto matcher = std::make_shared<re2::RE2>(makeRegexpPatternFromGlobs(archive_pattern));
    if (!matcher->ok())
    {
        throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
                        "Cannot compile regex from glob ({}): {}",
                        archive_pattern, matcher->error());
    }
    return [matcher](const std::string & p) mutable { return re2::RE2::FullMatch(p, *matcher); };
}

StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive::ObjectInfoInArchive(
    ObjectInfoPtr archive_object_,
    const std::string & path_in_archive_,
    std::shared_ptr<IArchiveReader> archive_reader_,
    IArchiveReader::FileInfo && file_info_,
    std::optional<size_t> archive_entry_index_)
    : archive_object(archive_object_), path_in_archive(path_in_archive_), archive_reader(archive_reader_), file_info(file_info_)
{
    relative_path_with_metadata.read_source_index = archive_object->relative_path_with_metadata.read_source_index;
    archive_entry_index = archive_entry_index_;
}

std::unique_ptr<ReadBufferFromFileBase> StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive::readFile() const
{
    if (archive_entry_index)
        return archive_reader->readFile(locateArchiveEntry(*archive_reader, path_in_archive, *archive_entry_index));
    return archive_reader->readFile(path_in_archive, /*throw_on_not_found=*/true);
}

StorageObjectStorageSource::ArchiveIterator::ArchiveIterator(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    std::unique_ptr<IObjectIterator> archives_iterator_,
    ContextPtr context_,
    ObjectInfos * read_keys_,
    bool ignore_archive_globs_)
    : WithContext(context_)
    , object_storage(object_storage_)
    , is_path_in_archive_with_globs(configuration_->isPathInArchiveWithGlobs())
    , list_archive_only(inputFormatDoesNotReadFile(configuration_->format))
    , archives_iterator(std::move(archives_iterator_))
    , filter(is_path_in_archive_with_globs ? createArchivePathFilter(configuration_->getPathInArchive()) : IArchiveReader::NameFilter{})
    , log(getLogger("ArchiveIterator"))
    , path_in_archive(is_path_in_archive_with_globs ? "" : configuration_->getPathInArchive())
    , read_keys(read_keys_)
    , ignore_archive_globs(ignore_archive_globs_)
{
}

std::shared_ptr<IArchiveReader>
StorageObjectStorageSource::ArchiveIterator::createArchiveReader(ObjectInfoPtr object_info) const
{
    const auto size = getKnownArchiveSize(object_info);
    return DB::createArchiveReader(
        object_info->getPath(),
        makeArchiveReadFunction(object_info->relative_path_with_metadata, object_storage, context, log, list_archive_only),
        size);
}

ObjectInfoPtr StorageObjectStorageSource::ArchiveIterator::next(size_t processor)
{
    std::unique_lock lock{next_mutex};
    IArchiveReader::FileInfo current_file_info{};
    std::optional<size_t> archive_entry_index;
    while (true)
    {
        if (filter)
        {
            if (!file_enumerator)
            {
                archive_object = archives_iterator->next(processor);
                if (!archive_object)
                {
                    LOG_TEST(log, "Archives are processed");
                    return {};
                }

                if (needsArchiveMetadata(archive_object))
                    archive_object->setObjectMetadata(getObjectMetadataForRead(*object_storage, archive_object->relative_path_with_metadata, /*with_tags=*/ false));

                archive_reader = createArchiveReader(archive_object);
                file_enumerator = archive_reader->firstFile();
                entry_positions.reset();
                if (!file_enumerator)
                    continue;
            }
            else if (!file_enumerator->nextFile() || ignore_archive_globs)
            {
                file_enumerator.reset();
                continue;
            }

            path_in_archive = file_enumerator->getFileName();
            archive_entry_index = entry_positions.onEntry(path_in_archive);
            LOG_TEST(log, "Path in archive: {}", path_in_archive);
            if (!filter(path_in_archive))
                continue;
            current_file_info = file_enumerator->getFileInfo();
        }
        else
        {
            archive_object = archives_iterator->next(processor);
            if (!archive_object)
                return {};

            if (needsArchiveMetadata(archive_object))
                archive_object->setObjectMetadata(getObjectMetadataForRead(*object_storage, archive_object->relative_path_with_metadata, /*with_tags=*/ false));

            archive_reader = createArchiveReader(archive_object);
            if (!archive_reader->fileExists(path_in_archive))
                continue;
            current_file_info = archive_reader->getFileInfo(path_in_archive);
        }
        break;
    }

    auto object_in_archive = std::make_shared<ObjectInfoInArchive>(
        archive_object, path_in_archive, archive_reader, std::move(current_file_info), archive_entry_index);

    if (read_keys != nullptr)
        read_keys->push_back(object_in_archive);

    return object_in_archive;
}

size_t StorageObjectStorageSource::ArchiveIterator::estimatedKeysCount()
{
    return archives_iterator->estimatedKeysCount();
}

}
