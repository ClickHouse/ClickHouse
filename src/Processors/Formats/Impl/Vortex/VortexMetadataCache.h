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
    /// The readers of a file add to its footer the layouts they build, so the weight is an estimate that counts them
    /// before they are there (`vortex_ffi_footer_memory_estimate`).
    size_t operator()(const FFI_VortexFooter & footer) const;
};

/// Parsed footers of Vortex files by the path and the version of the file: a file read again is opened without reading
/// and parsing its footer, which takes megabytes for a file of many columns and rows. The readers of a file also share
/// the layouts that they build from its footer.
class VortexMetadataCache : public CacheBase<String, FFI_VortexFooter, std::hash<String>, VortexMetadataCacheWeightFunction>
{
public:
    using Base = CacheBase<String, FFI_VortexFooter, std::hash<String>, VortexMetadataCacheWeightFunction>;

    VortexMetadataCache(size_t max_size_in_bytes, size_t max_count);

    /// The key of the version of `object`, or nothing if its metadata does not identify the content: only a strong
    /// version token does (`ObjectMetadata::getContentCacheToken`), so for example a local file modified in the last
    /// seconds is not cached. The key has the path that identifies the object among all storages
    /// (`RelativePathWithMetadata::path_for_content_cache`), because an object of another bucket or endpoint can have
    /// the same relative path and the same version token. It also has the identity of the credentials of the read
    /// (`RelativePathWithMetadata::credentials_identity_for_content_cache`), because a hit answers without a request
    /// with them. A version token that is an ETag gives a key only if the read checks it
    /// (`RelativePathWithMetadata::read_pinned_to_etag`). Otherwise a miss can keep the footer of another version
    /// under it, and a hit can open the bytes of another version with it.
    static std::optional<String> makeKey(const RelativePathWithMetadata & object);

    /// The footer under `key`, or null. Counts the hit or the miss.
    MappedPtr getFooter(const String & key);

private:
    void onEntryRemoval(size_t weight_loss, const MappedPtr & mapped) override;
};

using VortexMetadataCachePtr = std::shared_ptr<VortexMetadataCache>;

}

#endif
