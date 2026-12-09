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
extern const Event VortexMetadataCacheWeightLost;
}

namespace DB::Vortex
{

void VortexFooterDeleter::operator()(FFI_VortexFooter * footer) const
{
    vortex_ffi_footer_free(footer);
}

VortexCachedFooter::VortexCachedFooter(VortexFooterPtr footer_)
    : footer(std::move(footer_))
    , memory_bytes(vortex_ffi_footer_memory_bound(footer.get()))
{
}

size_t VortexCachedFooterWeight::operator()(const VortexCachedFooter & cached) const
{
    /// The cell, its key and its place in the cache come on top of the footer.
    static constexpr size_t overhead = 512;
    return cached.memory_bytes + overhead;
}

VortexMetadataCache::VortexMetadataCache(size_t max_size_in_bytes, size_t max_count)
    : Base(CurrentMetrics::VortexMetadataCacheBytes, CurrentMetrics::VortexMetadataCacheFiles, max_size_in_bytes, max_count)
{
}

std::optional<String> VortexMetadataCache::makeKey(const RelativePathWithMetadata & object)
{
    if (!object.metadata || !object.path_for_content_cache)
        return std::nullopt;
    auto token = object.metadata->getContentCacheToken();
    if (!token)
        return std::nullopt;
    /// A path cannot have a zero byte, so the key splits into the path and the token in one way only.
    return *object.path_for_content_cache + '\0' + *token;
}

void VortexMetadataCache::onEntryRemoval(size_t weight_loss, const MappedPtr &)
{
    ProfileEvents::increment(ProfileEvents::VortexMetadataCacheWeightLost, weight_loss);
}

}

#endif
