#include <base/pathToString.h>
#include <Interpreters/FileCache/FileCacheSettings.h>

#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/logger_useful.h>
#include <Common/filesystemHelpers.h>
#include <Storages/System/MutableColumnsAndConstraints.h>
#include <Interpreters/FileCache/FileCache.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <IO/ReadHelpers.h>
#include <IO/Operators.h>
#include <Columns/IColumn.h>

namespace fs = std::filesystem;

/// Keys that belong to the disk configuration layer (IDisk), not to the cache layer.
/// They must be skipped when loading cache settings to avoid UNKNOWN_SETTING errors.
[[clang::no_destroy]] static const std::set<std::string> non_cache_keys = {"type", "disk", "name", "data_background_cleanup", "thread_pool_size", "skip_access_check"};

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int LOGICAL_ERROR;
}

#define LIST_OF_FILE_CACHE_SETTINGS(DECLARE, ALIAS) \
    DECLARE(String, path, "", "Cache directory path", 0) \
    DECLARE(UInt64, max_size, 0, "Maximum cache size", 0) \
    DECLARE(UInt64, max_elements, FILECACHE_DEFAULT_MAX_ELEMENTS, "Maximum number of cache elements, e.g. file segments (limits number of files on filesystem)", 0) \
    DECLARE(UInt64, max_file_segment_size, FILECACHE_DEFAULT_MAX_FILE_SEGMENT_SIZE, "Maximum size of a single file segment", 0) \
    DECLARE(UInt64, boundary_alignment, FILECACHE_DEFAULT_FILE_SEGMENT_ALIGNMENT, "File segment alignment", 0) \
    DECLARE(UInt64, reserve_granularity, FILECACHE_DEFAULT_MAX_RESERVE_GRANULARITY, "Maximum size to reserve ahead of the downloaded size of a file segment, to take the cache lock less often. Starts from 0 for each reader/writer and grows with its repeated reservations up to this value. 0 disables reserve-ahead.", 0) \
    DECLARE(Bool, cache_on_write_operations, false, "Enables write-through cache (cache on INSERT and MERGE)", 0) \
    DECLARE(FileCachePolicy, cache_policy, FILECACHE_DEFAULT_CACHE_POLICY, "Cache eviction policy", 0) \
    DECLARE(Double, slru_size_ratio, FILECACHE_DEFAULT_SLRU_RATIO, "SLRU cache policy size ratio of protected to probationary elements", 0) \
    DECLARE(NonZeroUInt64, lru_batch_priority_increase_buffer_size, FILECACHE_DEFAULT_BATCH_PRIORITY_INCREASE_BUFFER_SIZE, "Capacity of each buffer of priority increases when `lru_batch_priority_increase` is enabled, from 2 to 256, rounded up to a power of two. Each priority queue has as many buffers as CPU cores, and a thread always adds to the same one. A cache hit which finds its buffer full applies it if the priority queue is not locked, and otherwise its increase is lost. Changes take effect after a server restart", 0) \
    DECLARE(NonZeroUInt64, lru_batch_priority_increase_max_applied_per_lock, FILECACHE_DEFAULT_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK, "Maximum number of buffered priority increases which the background maintenance task applies under one lock of the priority queue, when `lru_batch_priority_increase` is enabled, from 1 to 256. A cache hit which finds its buffer full applies that whole buffer", 0) \
    DECLARE(Bool, lru_batch_priority_increase, true, "On a cache hit, record the priority increase of the file segment and apply recorded increases to the priority queue in batches, instead of locking the queue on every hit. If false, every hit tries to lock the queue and the increase is lost when the queue is busy", 0) \
    DECLARE(NonZeroUInt64, lru_batch_priority_increase_max_delay_ms, 1000, "Maximum time in milliseconds for which a priority increase recorded by a cache hit waits before the background maintenance task applies it, when `lru_batch_priority_increase` is enabled. A reservation which evicts in the meantime does not see the increase", 0) \
    DECLARE(UInt64, background_download_threads, FILECACHE_DEFAULT_BACKGROUND_DOWNLOAD_THREADS, "Number of background download threads. Value 0 disables background download", 0) \
    DECLARE(UInt64, background_download_queue_size_limit, FILECACHE_DEFAULT_BACKGROUND_DOWNLOAD_QUEUE_SIZE_LIMIT, "Maximum number of file segments in the background download queue. Value 0 means no limit. Background download is disabled when background_download_threads is 0", 0) \
    DECLARE(UInt64, background_download_max_file_segment_size, FILECACHE_DEFAULT_MAX_FILE_SEGMENT_SIZE_WITH_BACKGROUND_DOWLOAD, "Alignment-rounded prefetch threshold for an already-started segment, not a cap on total segment size. Below this size, background download fills up to the value rounded up to boundary_alignment. Once downloaded_size reaches it, background download continues up to downloaded_size rounded up to boundary_alignment", 0) \
    DECLARE(NonZeroUInt64, load_metadata_threads, FILECACHE_DEFAULT_LOAD_METADATA_THREADS, "Maximum number of threads used to load cache metadata at server startup", 0) \
    DECLARE(Bool, load_metadata_asynchronously, false, "Enables asynchronous loading of metadata on server startup", 0) \
    DECLARE(NonZeroUInt64, background_cleanup_threads, FILECACHE_DEFAULT_BACKGROUND_CLEANUP_THREADS, "Maximum number of background cleanup threads. The cleanup removes each key which has no file segments left: the key from the cache metadata, its directory on disk together with any files which the cache does not know, and then the key prefix directory and the user directory if they became empty. It also removes the empty key directories found at server startup. One thread always runs, the others are started when cleanup tasks pile up and stop when none is left", 0) \
    DECLARE(NonZeroUInt64, background_cleanup_elements_per_thread, FILECACHE_DEFAULT_BACKGROUND_CLEANUP_ELEMENTS_PER_THREAD, "One more background cleanup thread is started when the number of keys waiting for cleanup reaches this value multiplied by the number of running cleanup threads", 0) \
    DECLARE(Double, keep_free_space_size_ratio, FILECACHE_DEFAULT_FREE_SPACE_SIZE_RATIO, "A ratio of free space which cache would try to uphold in the background", 0) \
    DECLARE(Double, keep_free_space_elements_ratio, FILECACHE_DEFAULT_FREE_SPACE_ELEMENTS_RATIO, "A ratio of free elements which cache would try to uphold in the background", 0) \
    DECLARE(UInt64, keep_free_space_remove_batch, FILECACHE_DEFAULT_FREE_SPACE_REMOVE_BATCH, "A remove batch size of cache elements made by background thread which upholds free space/elements ratio. 0 means that a batch is not limited", 0) \
    DECLARE(NonZeroUInt64, keep_free_space_eviction_threads, FILECACHE_DEFAULT_FREE_SPACE_EVICTION_THREADS, "Number of threads which perform the actual file segment removal (filesystem deletion) for the background free space/elements ratio keeping. The single background thread collects eviction candidates and frees their priority queue entries, while these threads do the lock-free removal in parallel", 0) \
    DECLARE(UInt64, keep_free_space_state_lock_timeout_ms, 1000, "Timeout in milliseconds to acquire the cache state lock in the background thread which upholds free space/elements ratio. When the timeout expires, the attempt is skipped and retried later. 0 means a single attempt without waiting", 0) \
    DECLARE(NonZeroUInt64, invalidated_entries_cleanup_interval_ms, 10000, "Idle interval in milliseconds of the background task which purges invalidated (lazily-removed) priority queue entries", 0) \
    DECLARE(NonZeroUInt64, invalidated_entries_cleanup_threshold, 1000, "Number of accumulated invalidated priority queue entries which triggers their background removal", 0) \
    DECLARE(NonZeroUInt64, invalidated_entries_cleanup_remove_batch, FILECACHE_DEFAULT_FREE_SPACE_REMOVE_BATCH, "Maximum number of invalidated priority queue entries removed under a single write lock per background iteration", 0) \
    DECLARE(Bool, enable_filesystem_query_cache_limit, false, "Deprecated setting, ignored. The per-query cache write limit was removed", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, cache_hits_threshold, 0, "Deprecated setting", 0) \
    DECLARE(Bool, enable_bypass_cache_with_threshold, false, "Undocumented. Not recommended for use", 0) \
    DECLARE(UInt64, bypass_cache_threshold, FILECACHE_BYPASS_THRESHOLD, "Undocumented. Not recommended for use", 0) \
    DECLARE(Bool, write_cache_per_user_id_directory, false, "Deprecated setting, ignored. The behavior is now determined automatically based on cache policy", SettingsTierType::OBSOLETE) \
    DECLARE(Bool, allow_dynamic_cache_resize, false, "Allow dynamic resize of filesystem cache", 0) \
    DECLARE(UInt64, dynamic_resize_lock_wait_ms, 1000, "Timeout in milliseconds to acquire the dynamic resize exclusive lock before skipping the resize attempt", 0) \
    DECLARE(Double, max_size_ratio_to_total_space, 0, "Ratio of `max_size` to total disk space", 0) \
    DECLARE(Bool, skip_cache_on_disk_failure, false, "If true, bypass filesystem cache operations silently on disk IO errors. If false (default), disk IO errors are propagated as startup failures.", 0) \
    DECLARE(Bool, use_split_cache, false, "Use separation of files to system/data.", 0) \
    DECLARE(Double, split_cache_ratio, 0.1, "Ratio of system segment to total size of cache for split_cache.", 0) \
    DECLARE(String, system_cache_extensions, ".txt,.json,.idx,.cidx,.dat", "Comma-separated list of file extensions that are classified as system cache segments when `use_split_cache` is enabled. When changed, existing cache entries remain in their previous segment type and are evicted naturally over time. Restart is required to change this setting.", 0) \
    DECLARE(UInt64, overcommit_eviction_evict_step, 10 * 1_MiB, "Eviction step in bytes for overcommit eviction policy. Used for keep_free_space_*_ratio settings", 0) \
    DECLARE(Double, check_cache_probability, 0.001, "Works only for debug or sanitizer build. Checks cache correctness by going through all cache and checking state of each cache element", 0) \
    DECLARE(UInt64, idle_client_ttl_sec, 7 * 24 * 60 * 60, "If non-zero and the cache policy tracks per-client usage, all cache entries that belong to a client (user_id) which has not been accessed for this many seconds are fully removed from the cache. Each access by the client refreshes the timer. Default is 1 week. Used by the distributed cache server.", 0) \
    DECLARE(UInt64, idle_client_check_interval_sec, 0, "How often the idle client eviction task runs, in seconds. Only meaningful when `idle_client_ttl_sec` is non-zero. 0 means an automatic value (`max(1, idle_client_ttl_sec / 10)`).", 0) \
    DECLARE(NonZeroUInt64, client_weight_persist_interval_sec, 300, "How often the per-client weights are written to disk, in seconds, so that a client which has not reconnected yet keeps its weight across a restart. The first write happens one interval after startup, and a clean shutdown writes them out as well. Only meaningful when the cache policy tracks per-client usage.", 0) \
    DECLARE(NonZeroUInt64, idle_client_eviction_threads, 4, "Maximum number of threads used to purge idle clients' cache. Only meaningful when `idle_client_ttl_sec` is non-zero.", 0) \
    DECLARE(Bool, expose_prometheus_eviction_metrics, false, "Expose Prometheus metrics for filesystem cache eviction activity (`filesystem_cache_evictions_total` etc.). Off by default. Can be toggled at runtime via `SYSTEM RELOAD CONFIG`.", 0) \
    DECLARE(Bool, expose_prometheus_eviction_metrics_per_user, false, "Additionally expose per-user-id eviction metrics. Requires `expose_prometheus_eviction_metrics`. Cardinality grows with distinct evicting users.", 0) \
    DECLARE(Bool, use_real_disk_size, false, "Account cached file reservations of this cache in filesystem block-aligned units (an approximation of the physical on-disk size, not the exact allocated size) instead of reserved bytes. This affects `current_size` of this cache. The process-wide `FilesystemCacheSize` metric and the eviction-size profile events sum over all caches, so they uniformly reflect the reservation footprint only when all caches use the same mode. Restart is required to change this setting.", 0) \
    DECLARE(NonZeroUInt64, drop_cache_threads, FILECACHE_DEFAULT_DROP_CACHE_THREADS, "Maximum number of threads used to remove cache keys in parallel on `SYSTEM DROP FILESYSTEM CACHE`. Value 1 means the removal is performed by the query thread alone", 0) \
    DECLARE(UInt64, efficiency_window_sec, 600, "Length of the cache efficiency window in seconds, at most 86400 (one day). In each window the cache splits its bytes into active (served from the cache in the window), passive (not served, in file segments with a cache hit in the window) and idle (in file segments with no cache hit in the window). 0 disables the tracking and the `FilesystemCacheEvictedNoHitBytes` event. Takes effect only after a server restart. Only bytes served from the cache count; a read that fills the cache does not. A hit counts the bytes that the cache fills into the read buffer (one buffer, `prefetch_buffer_size` by default, cut at the end of the read), not the bytes that the query decompresses.", 0) \

DECLARE_SETTINGS_TRAITS(FileCacheSettingsTraits, LIST_OF_FILE_CACHE_SETTINGS, FILE_CACHE_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(FileCacheSettingsTraits, LIST_OF_FILE_CACHE_SETTINGS, FileCacheSettings, FileCacheSetting)

FileCacheSettings::FileCacheSettings() : impl(std::make_unique<FileCacheSettingsImpl>())
{
}

FileCacheSettings::~FileCacheSettings() = default;

FILE_CACHE_SETTINGS_SUPPORTED_TYPES(FileCacheSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


FileCacheSettings::FileCacheSettings(const FileCacheSettings & settings)
    : impl(std::make_unique<FileCacheSettingsImpl>(*settings.impl))
{
}

FileCacheSettings::FileCacheSettings(FileCacheSettings && settings) noexcept = default;

FileCacheSettings & FileCacheSettings::operator=(FileCacheSettings && settings) noexcept = default;

bool FileCacheSettings::operator==(const FileCacheSettings & settings) const noexcept
{
    /// Compare the values of all settings. The comparison of `BaseSettings` looks only at the changed ones,
    /// so an implicit default would not be equal to the same value set explicitly.
    const auto other_settings = settings.impl->all();
    auto other_setting = other_settings.begin();
    for (const auto & setting : impl->all())
    {
        if (setting != *other_setting)
            return false;
        ++other_setting;
    }
    return true;
}

ColumnsDescription FileCacheSettings::getColumnsDescription()
{
    FileCacheSettingsImpl impl;
    ColumnsDescription result;

    result.add(
        ColumnDescription(
            "cache_name", make_intrusive<DataTypeString>(), "Cache name"));

    for (const auto & setting : impl.all())
    {
        ColumnDescription desc;
        desc.name = setting.getName();
        desc.type = [&]() -> DataTypePtr
        {
            const auto type_name = setting.getTypeName();
            if (type_name == "UInt64" || type_name == "NonZeroUInt64")
                return make_intrusive<DataTypeUInt64>();
            else if (type_name == "String")
                return make_intrusive<DataTypeString>();
            else if (type_name == "Bool")
                return make_intrusive<DataTypeUInt8>();
            else if (type_name == "Double")
                return make_intrusive<DataTypeFloat64>();
            else if (type_name == "FileCachePolicy")
                return make_intrusive<DataTypeString>();
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected type: {}", type_name);
        }();
        desc.comment = setting.getDescription();
        result.add(desc);
    }

    result.add(
        ColumnDescription(
            "is_initialized", make_intrusive<DataTypeUInt8>(), "Indicates whether cache was successfully initialized"));

    result.add(
        ColumnDescription(
            "current_size",
            make_intrusive<DataTypeUInt64>(),
            "Current cache size: the space currently charged to or held by the cache priority queue. "
            "It consists of the reserved sizes of the cache file segments plus the space temporarily held "
            "while a reservation or an eviction is in progress, so it can momentarily exceed the sum over "
            "the file segments in `system.filesystem_cache`. "
            "If `use_real_disk_size` is enabled for this cache, the reservations are accounted in filesystem "
            "block-aligned units instead, so the value approximates the space the cache occupies on disk"));
    result.add(
        ColumnDescription(
            "current_elements_num", make_intrusive<DataTypeUInt64>(), "Current cache elements (file segments) number"));
    result.add(
        ColumnDescription(
            "active_bytes", make_intrusive<DataTypeUInt64>(), "Unique bytes served from the cache in the last full efficiency window, rounded up to 64 KiB granules. Only bytes served from the cache count; a read that fills the cache does not. A hit counts the bytes that the cache fills into the read buffer (one buffer, `prefetch_buffer_size` by default, cut at the end of the read), not the bytes that the query decompresses."));
    result.add(
        ColumnDescription(
            "passive_bytes", make_intrusive<DataTypeUInt64>(), "Bytes not served from the cache in the last full efficiency window, in file segments with at least one cache hit in it"));
    result.add(
        ColumnDescription(
            "idle_bytes", make_intrusive<DataTypeUInt64>(), "Bytes of file segments with no cache hit in the last full efficiency window; temporary data is not counted"));
    result.add(
        ColumnDescription(
            "large_segments_active_bytes", make_intrusive<DataTypeUInt64>(), "The part of `active_bytes` in file segments with a range larger than `boundary_alignment`"));
    result.add(
        ColumnDescription(
            "large_segments_passive_bytes", make_intrusive<DataTypeUInt64>(), "The part of `passive_bytes` in file segments with a range larger than `boundary_alignment`"));
    result.add(
        ColumnDescription(
            "large_segments_idle_bytes", make_intrusive<DataTypeUInt64>(), "The part of `idle_bytes` in file segments with a range larger than `boundary_alignment`"));
    const auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeUInt64>());
    result.add(
        ColumnDescription(
            "file_segments_by_size", map_type, "The number of file segments by the size of their range. The key is the inclusive upper bound of the size bucket in bytes, or `inf`. Temporary data is not counted"));
    result.add(
        ColumnDescription(
            "bytes_by_segment_size", map_type, "Bytes by the size of the file segment range. The key is the inclusive upper bound of the size bucket in bytes, or `inf`. Temporary data is not counted"));

    return result;
}

void FileCacheSettings::dumpToSystemSettingsColumns(
    MutableColumnsAndConstraints & params,
    const std::string & cache_name,
    const FileCachePtr & cache) const
{
    MutableColumns & res_columns = params.res_columns;
    size_t i = 0;
    res_columns[i]->insert(cache_name);
    ++i;

    for (const auto & setting : impl->all())
    {
        res_columns[i]->insert(setting.getValue());
        ++i;
    }

    res_columns[i]->insert(cache->isInitialized());
    ++i;
    res_columns[i]->insert(cache->getUsedCacheSize());
    ++i;
    res_columns[i]->insert(cache->getFileSegmentsNum());
    ++i;

    const auto efficiency = cache->getEfficiency().getSnapshot();
    res_columns[i]->insert(efficiency.active_bytes);
    ++i;
    res_columns[i]->insert(efficiency.passive_bytes);
    ++i;
    res_columns[i]->insert(efficiency.idle_bytes);
    ++i;
    res_columns[i]->insert(efficiency.large_active_bytes);
    ++i;
    res_columns[i]->insert(efficiency.large_passive_bytes);
    ++i;
    res_columns[i]->insert(efficiency.large_idle_bytes);
    ++i;

    Map segments_by_size;
    Map bytes_by_size;
    const auto buckets = cache->getSegmentSizes().getBuckets();
    for (size_t bucket = 0; bucket < buckets.size(); ++bucket)
    {
        const String name = FileCacheSegmentSizes::getBucketName(bucket);
        segments_by_size.push_back(Tuple{name, buckets[bucket].segments});
        bytes_by_size.push_back(Tuple{name, buckets[bucket].bytes});
    }
    res_columns[i]->insert(segments_by_size);
    ++i;
    res_columns[i]->insert(bytes_by_size);
    ++i;
}

void FileCacheSettings::loadFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const std::string & cache_path_prefix_if_relative,
    const std::string & default_cache_path)
{
    if (!config.has(config_prefix))
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "There is no path '{}' in configuration file.", config_prefix);

    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(config_prefix, config_keys);

    for (const std::string & key : config_keys)
    {
        if (non_cache_keys.contains(key))
            continue;
        impl->set(key, config.getString(config_prefix + "." + key));
    }

    /// Every setting of the cache is an element this section supports, even if it is absent now:
    /// some of them are changed later by a configuration reload (see `FileCacheFactory::updateSettingsFromConfig`),
    /// which does not go through the disk. Look them up, so that a configuration tracking the read keys
    /// (`ConfigurationWithUsageTracking`, used for a definition of a disk) knows about them as well.
    for (const auto & setting : impl->all())
        config.has(config_prefix + "." + setting.getName());

    if ((*this)[FileCacheSetting::path].changed)
    {
        if (pathFromString((*this)[FileCacheSetting::path].value).is_relative())
        {
            if (cache_path_prefix_if_relative.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cache path prefix for relative paths was not provided");

            is_path_relative_in_config = true;
            (*this)[FileCacheSetting::path] = pathToGenericString(
                std::filesystem::absolute(pathFromString(cache_path_prefix_if_relative) / pathFromString((*this)[FileCacheSetting::path].value)));
        }
    }
    else if (!default_cache_path.empty())
    {
        (*this)[FileCacheSetting::path] = default_cache_path;
    }

    warnAboutObsoleteSettings();
    validate();
}

void FileCacheSettings::loadFromCollection(
    const NamedCollection & collection,
    const std::string & cache_path_prefix_if_relative)
{
    for (const auto & key : collection.getKeys())
    {
        if (non_cache_keys.contains(key))
            continue;
        impl->set(key, collection.get<String>(key));
    }

    if (pathFromString((*this)[FileCacheSetting::path].value).is_relative())
    {
        if (cache_path_prefix_if_relative.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cache path prefix for relative paths was not provided");

        is_path_relative_in_config = true;
        (*this)[FileCacheSetting::path] = pathToGenericString(
            std::filesystem::absolute(pathFromString(cache_path_prefix_if_relative) / pathFromString((*this)[FileCacheSetting::path].value)));
    }

    warnAboutObsoleteSettings();
    validate();
}

void FileCacheSettings::warnAboutObsoleteSettings() const
{
    for (const auto & setting : impl->allChanged())
    {
        if (setting.getTier() == SettingsTierType::OBSOLETE)
            LOG_WARNING(
                getLogger("FileCacheSettings"),
                "Filesystem cache setting `{}` is obsolete and has no effect: {}",
                setting.getName(), setting.getDescription());
    }
}

void FileCacheSettings::validate()
{
    auto & settings = *this;

    if (!settings[FileCacheSetting::path].changed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`path` is required parameter of cache configuration");

    if (pathFromString((*this)[FileCacheSetting::path].value).is_relative())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "`path` was not normalized to absolute: {}", (*this)[FileCacheSetting::path].value);

    if (!settings[FileCacheSetting::max_size].changed && !settings[FileCacheSetting::max_size_ratio_to_total_space].changed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Either `max_size` or `max_size_ratio_to_total_space` must be defined in cache configuration");

    if (settings[FileCacheSetting::max_size].changed && settings[FileCacheSetting::max_size_ratio_to_total_space].changed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`max_size` and `max_size_ratio_to_total_space` cannot be specified at the same time");

    if (settings[FileCacheSetting::max_size].changed && settings[FileCacheSetting::max_size] == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`max_size` cannot be 0");

    if (!(settings[FileCacheSetting::keep_free_space_size_ratio] >= 0 && settings[FileCacheSetting::keep_free_space_size_ratio] <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`keep_free_space_size_ratio` must be in range [0, 1]");

    if (!(settings[FileCacheSetting::keep_free_space_elements_ratio] >= 0 && settings[FileCacheSetting::keep_free_space_elements_ratio] <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`keep_free_space_elements_ratio` must be in range [0, 1]");

    if (!(settings[FileCacheSetting::check_cache_probability] >= 0 && settings[FileCacheSetting::check_cache_probability] <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`check_cache_probability` must be in range [0, 1]");

    if (settings[FileCacheSetting::use_split_cache]
        && !(settings[FileCacheSetting::split_cache_ratio] > 0 && settings[FileCacheSetting::split_cache_ratio] < 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`split_cache_ratio` must be in range (0, 1)");

    if (settings[FileCacheSetting::overcommit_eviction_evict_step] == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`overcommit_eviction_evict_step` cannot be zero");

    if (settings[FileCacheSetting::lru_batch_priority_increase_buffer_size] < FILECACHE_MIN_BATCH_PRIORITY_INCREASE_BUFFER_SIZE
        || settings[FileCacheSetting::lru_batch_priority_increase_buffer_size] > FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "`lru_batch_priority_increase_buffer_size` must be between {} and {}",
            FILECACHE_MIN_BATCH_PRIORITY_INCREASE_BUFFER_SIZE, FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE);

    if (settings[FileCacheSetting::lru_batch_priority_increase_max_applied_per_lock] > FILECACHE_MAX_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "`lru_batch_priority_increase_max_applied_per_lock` must not exceed {}",
            FILECACHE_MAX_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK);

    /// A longer window is of no use for the efficiency metrics, and the bound keeps the window length in milliseconds
    /// from overflowing.
    constexpr UInt64 max_efficiency_window_sec = 86400;
    if (settings[FileCacheSetting::efficiency_window_sec] > max_efficiency_window_sec)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`efficiency_window_sec` ({}) must not exceed {} (one day)",
            settings[FileCacheSetting::efficiency_window_sec].value, max_efficiency_window_sec);

    if (settings[FileCacheSetting::use_split_cache] && isOvercommitPolicy(settings[FileCacheSetting::cache_policy]))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`use_split_cache` is not supported with overcommit cache policies. "
            "`SplitFileCachePriority` merges and fans out eviction infos of its sub-priorities "
            "for total space cleanup, which the overcommit eviction cannot consume correctly");

    if (settings[FileCacheSetting::boundary_alignment] > settings[FileCacheSetting::max_file_segment_size])
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`boundary_alignment` ({}) must not exceed `max_file_segment_size` ({}): "
            "each file segment must be large enough to cover the alignment window",
            settings[FileCacheSetting::boundary_alignment].value,
            settings[FileCacheSetting::max_file_segment_size].value);

    if (settings[FileCacheSetting::max_size_ratio_to_total_space].changed)
    {
        if (settings[FileCacheSetting::max_size_ratio_to_total_space] <= 0 || settings[FileCacheSetting::max_size_ratio_to_total_space] > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`max_size_ratio_to_total_space` must be in range (0, 1]");

        fs::create_directories(pathFromString(settings[FileCacheSetting::path].value));
        struct statvfs stat = getStatVFS(settings[FileCacheSetting::path]);
        const auto total_space = stat.f_blocks * stat.f_frsize;
        settings[FileCacheSetting::max_size] =
            static_cast<UInt64>(std::floor(settings[FileCacheSetting::max_size_ratio_to_total_space].value * static_cast<double>(total_space)));

        LOG_INFO(
            getLogger("FileCacheSettings"),
            "Using max_size as ratio {} to total disk space on path {}: {} (total space: {})",
            settings[FileCacheSetting::max_size_ratio_to_total_space].value,
            settings[FileCacheSetting::path].value,
            settings[FileCacheSetting::max_size].value, total_space);
    }

    /// With an SLRU policy, a file segment must fit whole into each SLRU queue
    /// (of both the data and the system part with `use_split_cache`).
    const auto policy = settings[FileCacheSetting::cache_policy].value;
    if (policy == FileCachePolicy::SLRU || policy == FileCachePolicy::SLRU_OVERCOMMIT)
    {
        if (!(settings[FileCacheSetting::slru_size_ratio] > 0 && settings[FileCacheSetting::slru_size_ratio] < 1))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`slru_size_ratio` must be in range (0, 1)");

        /// The same rounding as in `SplitFileCachePriority` and `SLRUFileCachePriority`.
        auto get_ratio = [](size_t total, double ratio)
        {
            return static_cast<size_t>(std::lround(static_cast<double>(total) * ratio));
        };

        const size_t max_size = settings[FileCacheSetting::max_size];
        const double ratio = settings[FileCacheSetting::slru_size_ratio];
        auto get_smallest_queue_size = [&](size_t size) { return std::min(get_ratio(size, ratio), get_ratio(size, 1 - ratio)); };

        size_t smallest_queue_size = get_smallest_queue_size(max_size);
        if (settings[FileCacheSetting::use_split_cache])
        {
            const double system_ratio = settings[FileCacheSetting::split_cache_ratio];
            smallest_queue_size = std::min(
                get_smallest_queue_size(get_ratio(max_size, 1 - system_ratio)),
                get_smallest_queue_size(get_ratio(max_size, system_ratio)));
        }

        if (settings[FileCacheSetting::max_file_segment_size] > smallest_queue_size)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`max_file_segment_size` ({}) must not exceed the size of each SLRU queue ({} with `max_size` {}): "
                "a file segment must fit whole into the protected and the probationary queue",
                settings[FileCacheSetting::max_file_segment_size].value, smallest_queue_size, max_size);
    }
}

}
