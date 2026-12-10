#include <Processors/Formats/Impl/Vortex/VortexMetadataCache.h>

#if USE_VORTEX

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>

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
    return vortex_ffi_footer_memory_estimate(&footer) + SIZE_IN_MEMORY_OVERHEAD;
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
    /// Neither a path nor an identity has a zero byte, so the key splits into its parts in one way only.
    return *object.path_for_content_cache + '\0' + *object.credentials_identity_for_content_cache + '\0' + *token;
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
