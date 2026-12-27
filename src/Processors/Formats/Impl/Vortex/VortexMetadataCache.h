#pragma once

#include "config.h"

#if USE_VORTEX

#include <Common/CacheBase.h>
#include <base/types.h>

#include <memory>
#include <optional>

struct FFI_VortexFooter;

namespace DB
{
struct RelativePathWithMetadata;
}

namespace DB::Vortex
{

struct VortexMetadataCacheWeightFunction
{
    /// Counts also the layouts that readers add to the footer later, see `vortex_ffi_footer_memory_estimate`.
    size_t operator()(const FFI_VortexFooter & footer) const;
};

/// Parsed footers of Vortex files by the path and the version of the file. A file read again is opened without reading
/// and parsing its footer, and its readers share the layouts they build from it.
class VortexMetadataCache : public CacheBase<String, FFI_VortexFooter, std::hash<String>, VortexMetadataCacheWeightFunction>
{
public:
    using Base = CacheBase<String, FFI_VortexFooter, std::hash<String>, VortexMetadataCacheWeightFunction>;

    VortexMetadataCache(size_t max_size_in_bytes, size_t max_count);

    /// The key of the version of `object`, or nothing if the read can get bytes of another version. The key has the path
    /// of the object among all storages, the identity of the credentials of the read, because a hit sends no request
    /// with them, and the version token (`ObjectMetadata::getContentCacheToken`). An ETag token needs a read that
    /// checks it (`RelativePathWithMetadata::read_pinned_to_etag`).
    static std::optional<String> makeKey(const RelativePathWithMetadata & object);

    /// The footer under `key`, or null. Counts the hit or the miss.
    MappedPtr getFooter(const String & key);

private:
    void onEntryRemoval(size_t weight_loss, const MappedPtr & mapped) override;
};

using VortexMetadataCachePtr = std::shared_ptr<VortexMetadataCache>;

}

#endif
