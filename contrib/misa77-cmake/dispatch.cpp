/// The functions of `misa77/misa77.h`, for the single copy of the codecs that ClickHouse builds.
///
/// This file replaces `src/compress.cpp` and `src/decompress.cpp` of misa77, which choose between the per-ISA copies
/// of the codecs at run time; see CMakeLists.txt for why ClickHouse builds one copy. The other difference is that
/// `compress` lets the exceptions of the compressors through (they allocate their state), instead of reporting
/// a failure without a cause.

#include "compress_dispatch.h"
#include "decompress_dispatch.h"
#include "format.h"
#include "util.h"

#include "misa77/misa77.h"

/// When misa77 is updated, compare `src/compress.cpp` and `src/decompress.cpp` of the new version with the functions
/// below, and make sure that the new version reads the streams of the old one: the format is not stable before 1.0,
/// and ClickHouse stores these streams on disk (see `CompressionCodecMISA77`).
static_assert(MISA77_VERSION_NUMBER == 900, "misa77 was updated: review contrib/misa77-cmake/dispatch.cpp");

#define MISA77_CONCAT_IMPL(a, b) a##b
#define MISA77_CONCAT(a, b) MISA77_CONCAT_IMPL(a, b)

namespace misa77
{

uint64_t compress_bound(uint64_t src_size, config cfg)
{
    if (!config::valid_level(cfg.level))
        return 0;
    if (cfg.level >= config::min_elz_level)
        return entropy::compressed_size_bound(src_size);
    /// The top pure LZ level is the only one that writes the heavy format.
    if (cfg.level == config::max_lz_level)
        return heavy::compressed_size_bound(src_size);
    return light::compressed_size_bound(src_size);
}

uint64_t compress(const uint8_t * __restrict src, uint64_t src_size, uint8_t * __restrict dst, uint64_t dst_cap, config cfg)
{
    if (src_size > max_src_size || !config::valid_level(cfg.level))
        return 0;
    return MISA77_CONCAT(compress_, MISA77_VARIANT)(src, src_size, dst, dst_cap, cfg);
}

uint64_t decompressed_size(const uint8_t * src)
{
    return loadu8(src) & size_mask;
}

uint64_t decompressed_buffer_bound(uint64_t src_size)
{
    return src_size;
}

uint64_t decompress(const uint8_t * __restrict src, uint64_t src_size, uint8_t * __restrict dst, uint64_t dst_cap)
{
    /// The shortest stream is the header of an empty input.
    if (src_size < header_size)
        return 0;
    return MISA77_CONCAT(decompress_, MISA77_VARIANT)(src, src_size, dst, dst_cap);
}

}
