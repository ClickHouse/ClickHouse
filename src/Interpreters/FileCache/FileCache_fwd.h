#pragma once
#include <memory>
#include <Core/FileCachePolicy.h>

namespace DB
{

static constexpr int FILECACHE_DEFAULT_MAX_FILE_SEGMENT_SIZE = 32 * 1024 * 1024; /// 32Mi
static constexpr int FILECACHE_DEFAULT_FILE_SEGMENT_ALIGNMENT = 4 * 1024 * 1024; /// 4Mi
static constexpr int FILECACHE_DEFAULT_MAX_RESERVE_GRANULARITY = 4 * 1024 * 1024; /// 4Mi. 0 disables reserve-ahead.
static constexpr int FILECACHE_DEFAULT_MAX_FILE_SEGMENT_SIZE_WITH_BACKGROUND_DOWLOAD = 4 * 1024 * 1024; /// 4Mi
static constexpr int FILECACHE_DEFAULT_BACKGROUND_DOWNLOAD_THREADS = 5;
static constexpr int FILECACHE_DEFAULT_BACKGROUND_DOWNLOAD_QUEUE_SIZE_LIMIT = 5000;
static constexpr int FILECACHE_DEFAULT_LOAD_METADATA_THREADS = 16;
static constexpr int FILECACHE_DEFAULT_BACKGROUND_CLEANUP_THREADS = 8;
static constexpr int FILECACHE_DEFAULT_BACKGROUND_CLEANUP_ELEMENTS_PER_THREAD = 1000;
static constexpr int FILECACHE_DEFAULT_DROP_CACHE_THREADS = 16;
static constexpr int FILECACHE_DEFAULT_MAX_ELEMENTS = 10000000;
static constexpr size_t FILECACHE_BYPASS_THRESHOLD = 256 * 1024 * 1024;
static constexpr double FILECACHE_DEFAULT_FREE_SPACE_SIZE_RATIO = 0; /// Disabled.
static constexpr double FILECACHE_DEFAULT_FREE_SPACE_ELEMENTS_RATIO = 0; /// Disabled.
static constexpr int FILECACHE_DEFAULT_FREE_SPACE_REMOVE_BATCH = 250;
static constexpr int FILECACHE_DEFAULT_FREE_SPACE_EVICTION_THREADS = 1;
static constexpr size_t FILECACHE_DEFAULT_BATCH_PRIORITY_INCREASE_BUFFER_SIZE = 32;
static constexpr size_t FILECACHE_DEFAULT_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK = 64;
static constexpr size_t FILECACHE_MIN_BATCH_PRIORITY_INCREASE_BUFFER_SIZE = 2;
static constexpr size_t FILECACHE_MAX_BATCH_PRIORITY_INCREASE_BUFFER_SIZE = 256;
static constexpr size_t FILECACHE_MAX_BATCH_PRIORITY_INCREASE_MAX_APPLIED_PER_LOCK = 256;
static constexpr auto FILECACHE_DEFAULT_CONFIG_PATH = "filesystem_caches";

static constexpr auto FILECACHE_DEFAULT_CACHE_POLICY = FileCachePolicy::SLRU;

/// Whether the policy tracks cache usage per client and evicts across clients
/// proportionally to their weights.
constexpr bool isOvercommitPolicy(FileCachePolicy policy)
{
    return policy == FileCachePolicy::LRU_OVERCOMMIT || policy == FileCachePolicy::SLRU_OVERCOMMIT;
}

/// SLRU ratio of 0.6 means:
/// 60% of cache for protected elements.
/// 40% of cache for probationary elements.
static constexpr double FILECACHE_DEFAULT_SLRU_RATIO = 0.6;

class FileCache;
using FileCachePtr = std::shared_ptr<FileCache>;

struct FileCacheSettings;
struct FileCacheKey;
struct FileCacheUserInfo;

}
