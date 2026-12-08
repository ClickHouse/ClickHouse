#pragma once
#include <chrono>
#include <filesystem>
#include <functional>
#include <mutex>
#include <IO/CompressionMethod.h>
#include <base/defines.h>
#include "config.h"

#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/logger_useful.h>
#include <Poco/JSON/Object.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

namespace ProfileEvents
{
    extern const Event IcebergMetadataFilesCacheMisses;
    extern const Event IcebergMetadataFilesCacheStaleMisses;
    extern const Event IcebergMetadataFilesCacheHits;
    extern const Event IcebergMetadataFilesCacheWeightLost;
}

#if USE_AVRO

#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>

namespace CurrentMetrics
{
    extern const Metric IcebergMetadataFilesCacheBytes;
    extern const Metric IcebergMetadataFilesCacheFiles;
}

namespace DB
{

namespace Iceberg
{
struct MetadataFileWithInfo
{
    Int32 version{};
    String path;
    CompressionMethod compression_method{};
    /// The catalog pointer `path` was resolved from, exactly as the catalog returned it. Empty without a catalog.
    String catalog_metadata_location{};
};
}

struct LatestMetadataVersion
{
    /// time when it's been received from the remote catalog and cached
    std::chrono::time_point<std::chrono::system_clock> cached_at;
    /// the actual metadata version reference
    Iceberg::MetadataFileWithInfo latest_metadata;
};
using LatestMetadataVersionPtr = std::shared_ptr<LatestMetadataVersion>;

/// The structure that can identify a manifest file. We store it in cache.
/// And we can get `ManifestFileContent` from cache by ManifestFileEntry.
struct ManifestFileCacheKey
{
    Iceberg::IcebergPathFromMetadata manifest_file_path;
    size_t manifest_file_byte_size;
    Int64 added_sequence_number;
    Int64 added_snapshot_id;
    Iceberg::ManifestFileContentType content_type;
    /// Partition spec the manifest was written with, needed to rewrite each manifest under its own spec during compaction after partition evolution.
    Int32 partition_spec_id;
    Iceberg::PartitionFieldSummaries partition_summaries;
    Int64 live_files_count;
    std::optional<UInt64> first_row_id;
};

using ManifestFileCacheKeys = std::vector<ManifestFileCacheKey>;

/// We have three kinds of metadata files in iceberg: metadata object, manifest list and manifest files.
/// For simplicity, we keep them in the same cache.
struct IcebergMetadataFilesCacheCell : private boost::noncopyable
{
    /// Latest metadata version by table path, or by file path: parsed metadata.json (never modified, writers modify a `deepCopy`), manifest list keys, manifest file.
    std::variant<Poco::JSON::Object::Ptr, LatestMetadataVersionPtr, ManifestFileCacheKeys, Iceberg::ManifestFileCacheableInfo> cached_element;
    size_t memory_bytes;
    /// Set once the parsed metadata.json has passed the check of getOrSetTableMetadata's `validate_fn`.
    std::once_flag table_metadata_validated;

    IcebergMetadataFilesCacheCell(Poco::JSON::Object::Ptr metadata_json_object, size_t metadata_json_str_size)
        : cached_element(std::move(metadata_json_object))
        , memory_bytes(4 * metadata_json_str_size + SIZE_IN_MEMORY_OVERHEAD)
    {
    }
    explicit IcebergMetadataFilesCacheCell(LatestMetadataVersionPtr latest_metadata_version)
        : cached_element(latest_metadata_version)
        , memory_bytes(getMemorySizeOfMetadataVersion(latest_metadata_version) + SIZE_IN_MEMORY_OVERHEAD)
    {
    }
    explicit IcebergMetadataFilesCacheCell(ManifestFileCacheKeys && manifest_file_cache_keys_)
        : cached_element(std::move(manifest_file_cache_keys_))
        , memory_bytes(getMemorySizeOfManifestCacheKeys(std::get<ManifestFileCacheKeys>(cached_element)) + SIZE_IN_MEMORY_OVERHEAD)
    {
    }
    explicit IcebergMetadataFilesCacheCell(Iceberg::ManifestFileCacheableInfo manifest_file_)
        : cached_element(std::move(manifest_file_))
        , memory_bytes(3 * std::get<Iceberg::ManifestFileCacheableInfo>(cached_element).file_bytes_size + SIZE_IN_MEMORY_OVERHEAD)
    {
    }

    [[nodiscard]] const Poco::JSON::Object::Ptr & getMetadataObject() const { return std::get<Poco::JSON::Object::Ptr>(cached_element); }

private:
    static constexpr size_t SIZE_IN_MEMORY_OVERHEAD = 200; /// we always underestimate the size of an object;

    static size_t getMemorySizeOfMetadataVersion(const LatestMetadataVersionPtr & metadata_version)
    {
        chassert(metadata_version);
        return sizeof(LatestMetadataVersion) + metadata_version->latest_metadata.path.size();
    }

    static size_t getMemorySizeOfManifestCacheKeys(const ManifestFileCacheKeys & manifest_file_cache_keys)
    {
         size_t total_size = 0;
         for (const auto & entry: manifest_file_cache_keys)
         {
             total_size += sizeof(ManifestFileCacheKey) + entry.manifest_file_path.serialize().capacity();
             total_size += entry.partition_summaries.capacity() * sizeof(Iceberg::PartitionFieldSummary);
             for (const auto & summary : entry.partition_summaries)
             {
                 if (summary.lower_bound.has_value())
                     total_size += summary.lower_bound->capacity();
                 if (summary.upper_bound.has_value())
                     total_size += summary.upper_bound->capacity();
             }
         }
         return total_size;
    }

};

struct IcebergMetadataFilesCacheWeightFunction
{
    size_t operator()(const IcebergMetadataFilesCacheCell & cell) const
    {
        return cell.memory_bytes;
    }
};

class IcebergMetadataFilesCache : public CacheBase<String, IcebergMetadataFilesCacheCell, std::hash<String>, IcebergMetadataFilesCacheWeightFunction>
{
public:
    using Base = CacheBase<String, IcebergMetadataFilesCacheCell, std::hash<String>, IcebergMetadataFilesCacheWeightFunction>;

    IcebergMetadataFilesCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_count, double size_ratio)
        : Base(cache_policy, CurrentMetrics::IcebergMetadataFilesCacheBytes, CurrentMetrics::IcebergMetadataFilesCacheFiles, max_size_in_bytes, max_count, size_ratio)
    {}

    /// `data_source_description` is the canonical identity of the physical backend (e.g.
    /// `IObjectStorageConfiguration::getDataSourceDescription`). It must always be included so
    /// that two different backends sharing a bucket/container name and table path never collide.
    /// The spelling a path is written in must not decide cache identity. Local storage and the
    /// Iceberg path resolver accept `/table/` and `/table/./` as one directory, so a writer that
    /// invalidates its own spelling would leave the other one's entry live over the same directory
    /// for the whole staleness window. A path with no scheme is a filesystem path, so it is made
    /// absolute and resolved through symlinks; `weakly_canonical` is used because the metadata file
    /// need not exist yet. An object key under a `scheme://` location is not a filesystem path and
    /// is left as it is.
    static String canonicalizeCachePath(const String & path)
    {
        if (path.contains("://"))
            return path;

        return std::filesystem::weakly_canonical(std::filesystem::path(path)).string();
    }

    static String getKey(const String & data_source_description, const String & table_uuid, const String & data_path)
    {
        return data_source_description + '\0' + table_uuid + '\0' + canonicalizeCachePath(data_path);
    }

    /// Key for the latest-metadata-version cell (see `getOrSetLatestMetadataVersion`), which is
    /// referenced by `table_path` alone rather than by the uuid+path pair `getKey` composes: which
    /// file under `metadata/` is the latest one is a property of the table root, not of the
    /// `table-uuid` recorded inside it. Two roots can carry the same `table-uuid` -- copying a
    /// table's directory copies its metadata verbatim -- so referencing this cell by `table-uuid`
    /// would let one root's selection be reused for the other, pointing at a metadata file that
    /// does not exist under the reader's root. Needs `data_source_description` mixed in for the
    /// same reason as `getKey`.
    static String getLatestVersionKey(const String & data_source_description, const String & table_path)
    {
        return data_source_description + '\0' + canonicalizeCachePath(table_path);
    }

    /// Probe the cache without insert-on-miss and without counting anything. The caller must verify
    /// what it got -- the `table-uuid` and the `location` of a metadata JSON, since a key can
    /// collide -- and is responsible for recording `IcebergMetadataFilesCacheHits` / `Misses` once
    /// the outcome is known: a cell that is found but fails verification is not a hit.
    /// Returns null on a miss, and also when the key holds something other than a metadata JSON.
    MappedPtr tryGetTableMetadataCell(const String & data_path)
    {
        auto cell = Base::get(data_path);
        if (!cell || !std::get_if<Poco::JSON::Object::Ptr>(&cell->cached_element))
            return nullptr;
        return cell;
    }

    /// Store a cell the caller has already verified, without counting anything: the lookup that
    /// produced it was counted by the caller (see `tryGetTableMetadataCell`).
    void setTableMetadata(const String & data_path, const MappedPtr & cell)
    {
        Base::set(data_path, cell);
    }

    /// If `validate_fn` is given, it checks the parsed metadata.json (and throws if it is invalid) until it succeeds once for the entry:
    /// the entry may have been loaded by a caller that does not validate it.
    template <typename LoadFunc>
    MappedPtr getOrSetTableMetadataCell(
        const String & data_path, LoadFunc && load_fn, const std::function<void(const Poco::JSON::Object &)> & validate_fn = {})
    {
        auto result = Base::getOrSet(data_path, load_fn);
        if (result.second)
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheHits);
        auto & cell = *result.first;
        if (validate_fn)
            std::call_once(cell.table_metadata_validated, [&] { validate_fn(*cell.getMetadataObject()); });
        return result.first;
    }

    template <typename LoadFunc>
    Poco::JSON::Object::Ptr getOrSetTableMetadata(
        const String & data_path, LoadFunc && load_fn, const std::function<void(const Poco::JSON::Object &)> & validate_fn = {})
    {
        return getOrSetTableMetadataCell(data_path, std::forward<LoadFunc>(load_fn), validate_fn)->getMetadataObject();
    }

    template <typename LoadFunc>
    ManifestFileCacheKeys getOrSetManifestFileCacheKeys(const String & data_path, LoadFunc && load_fn)
    {
        auto load_fn_wrapper = [&]()
        {
            auto && manifest_file_cache_keys = load_fn();
            return std::make_shared<IcebergMetadataFilesCacheCell>(std::move(manifest_file_cache_keys));
        };
        auto result = Base::getOrSet(data_path, load_fn_wrapper);
        if (result.second)
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheHits);
        return std::get<ManifestFileCacheKeys>(result.first->cached_element);
    }

    template <typename LoadFunc>
    Iceberg::ManifestFileCacheableInfo getOrSetManifestFile(const String & data_path, LoadFunc && load_fn)
    {
        auto load_fn_wrapper = [&]()
        {
            Iceberg::ManifestFileCacheableInfo manifest_file = load_fn();
            return std::make_shared<IcebergMetadataFilesCacheCell>(manifest_file);
        };
        auto result = Base::getOrSet(data_path, load_fn_wrapper);
        if (result.second)
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheHits);
        return std::get<Iceberg::ManifestFileCacheableInfo>(result.first->cached_element);
    }

    /// A miss is not counted: the caller is expected to load the file with `getOrSetManifestFile`, which counts it.
    std::optional<Iceberg::ManifestFileCacheableInfo> tryGetManifestFile(const String & data_path)
    {
        auto cell = Base::get(data_path);
        if (!cell)
            return std::nullopt;
        ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheHits);
        return std::get<Iceberg::ManifestFileCacheableInfo>(cell->cached_element);
    }

    template <typename LoadFunc>
    LatestMetadataVersionPtr getOrSetLatestMetadataVersion(
        const String & data_source_description, const String & table_path, LoadFunc && load_fn, time_t tolerated_staleness_ms)
    {
        /// NOTE: the cell is referenced by the table path alone, so it is visible to any query on
        ///       that path. Callers whose selection of the latest metadata file depends on
        ///       anything else (namely the explicit `iceberg_metadata_table_uuid` way, which
        ///       filters `metadata/` by `table-uuid`) must not use this cache at all.

        /// This caching method for latest metadata version:
        /// 1.    Takes a single key to reference a table - its path
        /// 2.    Probes the cache only if stale values are tolerated - sometimes we just have to force the latest value from the remote catalog and to cache it
        /// 3.    If the value needs to be forced via the remote catalog, we first load it, then we place it in cache

        /// NOTE: There're couple of caveats and nuances regarding current implementation
        ///       (a) can't use getOrSet (as should've) at the moment - because load_fn accesses the same cache to extract uuid from the metadata.json file
        ///       (b) also can't use getOrSet - because there's no mechanism to disregard the existing value because of its staleness
        ///       For now the potential impact of these nuances is considered low for the potential gain - in the worst case, we'll call remote catalog more than once, which is still better than now
        /// TODO:
        ///       (a) will be solved by moving to AsyncIterator for Iceberg - the loading process should be decoupled, refactored and broken down into independent pieces;
        ///                   and later by refactoring caching to create a new logical layer of snapshot caching
        ///       (b) #97410 will address several design flaws of CacheBase + will introduce custom predicates for get/set operations

        /// tolerated_staleness_ms=0 would mean that a non-cached value is required
        if (tolerated_staleness_ms > 0)
        {
            auto found = Base::get(getLatestVersionKey(data_source_description, table_path));

            if (found)
            {
                LatestMetadataVersionPtr cell = std::get<LatestMetadataVersionPtr>(found->cached_element);
                if (std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - cell->cached_at).count() <= tolerated_staleness_ms)
                {
                    /// the cached element is found and it's not stale accurding to our expectation
                    ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheHits);
                    return cell;
                }
                else
                {
                    ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheStaleMisses);
                }
            }
            else
            {
                ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheMisses);
            }
        }

        LatestMetadataVersionPtr cell = std::make_shared<LatestMetadataVersion>();
        cell->latest_metadata = load_fn();
        cell->cached_at = std::chrono::system_clock::now();

        Base::set(getLatestVersionKey(data_source_description, table_path), std::make_shared<IcebergMetadataFilesCacheCell>(cell));

        return cell;
    }


private:
    /// Called for each individual entry being evicted from cache
    void onEntryRemoval(const size_t weight_loss, const MappedPtr & mapped_ptr) override
    {
        ProfileEvents::increment(ProfileEvents::IcebergMetadataFilesCacheWeightLost, weight_loss);
        UNUSED(mapped_ptr);
    }
};

using IcebergMetadataFilesCachePtr = std::shared_ptr<IcebergMetadataFilesCache>;
using IcebergMetadataFilesCacheCellPtr = std::shared_ptr<IcebergMetadataFilesCacheCell>;

}
#endif
