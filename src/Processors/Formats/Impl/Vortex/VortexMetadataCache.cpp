#include <Processors/Formats/Impl/Vortex/VortexMetadataCache.h>

#if USE_VORTEX

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>

#include <fmt/format.h>

#include <algorithm>

#include <vortex_ffi.h>

namespace CurrentMetrics
{
extern const Metric VortexMetadataCacheBytes;
extern const Metric VortexMetadataCacheFiles;
}

namespace ProfileEvents
{
extern const Event VortexMetadataCacheHits;
extern const Event VortexMetadataCacheMisses;
extern const Event VortexMetadataCacheWeightLost;
}

namespace DB::Vortex
{

size_t VortexMetadataCacheWeightFunction::operator()(const FFI_VortexFooter & footer) const
{
    /// The cell, its key and its place in the cache.
    static constexpr size_t SIZE_IN_MEMORY_OVERHEAD = 512;
    /// A weight over the size of the cache only makes the footer leave it at once. The cap keeps the sum of the weights
    /// far from overflowing, which the cache policies do not survive, whatever size a file claims.
    static constexpr size_t MAX_WEIGHT = 1ULL << 48;
    return std::min<size_t>(vortex_ffi_footer_memory_estimate(&footer), MAX_WEIGHT) + SIZE_IN_MEMORY_OVERHEAD;
}

VortexMetadataCache::VortexMetadataCache(size_t max_size_in_bytes, size_t max_count)
    : Base(CurrentMetrics::VortexMetadataCacheBytes, CurrentMetrics::VortexMetadataCacheFiles, max_size_in_bytes, max_count)
{
}

std::optional<String> VortexMetadataCache::makeKey(const RelativePathWithMetadata & object)
{
    if (!object.metadata || !object.path_for_content_cache || !object.credentials_identity_for_content_cache)
        return std::nullopt;
    auto token = object.metadata->getContentCacheToken();
    if (!token)
        return std::nullopt;
    /// An immutable content id needs no check of the read.
    if (object.metadata->isEtagUsableAsCacheKey() && !object.read_pinned_to_etag)
        return std::nullopt;
    /// Each part has its length before it, so that the key splits into its parts in one way only, whatever bytes they have.
    const String & path = *object.path_for_content_cache;
    const String & identity = *object.credentials_identity_for_content_cache;
    return fmt::format("{}:{}{}:{}{}:{}", path.size(), path, identity.size(), identity, token->size(), *token);
}

VortexMetadataCache::MappedPtr VortexMetadataCache::getFooter(const String & key)
{
    auto footer = get(key);
    ProfileEvents::increment(footer ? ProfileEvents::VortexMetadataCacheHits : ProfileEvents::VortexMetadataCacheMisses);
    return footer;
}

void VortexMetadataCache::onEntryRemoval(size_t weight_loss, const MappedPtr &)
{
    ProfileEvents::increment(ProfileEvents::VortexMetadataCacheWeightLost, weight_loss);
}

}

#endif
