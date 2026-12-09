#pragma once

#include "config.h"

#if USE_VORTEX

#include <Common/CacheBase.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <memory>
#include <optional>

struct FFI_VortexFooter;

namespace DB
{
struct RelativePathWithMetadata;
}

namespace DB::Vortex
{

struct VortexFooterDeleter
{
    void operator()(FFI_VortexFooter * footer) const;
};
using VortexFooterPtr = std::unique_ptr<FFI_VortexFooter, VortexFooterDeleter>;

/// The parsed footer of one version of a Vortex file.
struct VortexCachedFooter : private boost::noncopyable
{
    explicit VortexCachedFooter(VortexFooterPtr footer_);

    const VortexFooterPtr footer;
    /// An upper bound of the memory that `footer` keeps (`vortex_ffi_footer_memory_bound`): the readers of the file add
    /// to it the layouts they build, so the weight in the cache has to count them before they are there.
    const size_t memory_bytes;
};

struct VortexCachedFooterWeight
{
    size_t operator()(const VortexCachedFooter & cached) const;
};

/// Parsed footers of Vortex files by the path and the version of the file: a file read again is opened without reading
/// and parsing its footer, which takes megabytes for a file of many columns and rows. The readers of a file also share
/// the layouts that they build from its footer.
class VortexMetadataCache : public CacheBase<String, VortexCachedFooter, std::hash<String>, VortexCachedFooterWeight>
{
public:
    using Base = CacheBase<String, VortexCachedFooter, std::hash<String>, VortexCachedFooterWeight>;

    VortexMetadataCache(size_t max_size_in_bytes, size_t max_count);

    /// The key of the version of `object`, or nothing if its metadata does not identify the content: only a strong
    /// version token does (`ObjectMetadata::getContentCacheToken`), so for example a local file modified in the last
    /// seconds is not cached. The key has the path that identifies the object among all storages
    /// (`RelativePathWithMetadata::path_for_content_cache`), because an object of another bucket or endpoint can have
    /// the same relative path and the same version token.
    static std::optional<String> makeKey(const RelativePathWithMetadata & object);

private:
    void onEntryRemoval(size_t weight_loss, const MappedPtr & mapped) override;
};

using VortexMetadataCachePtr = std::shared_ptr<VortexMetadataCache>;

}

#endif
