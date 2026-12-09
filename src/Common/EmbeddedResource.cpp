#include <Common/EmbeddedResource.h>

#include <Common/Exception.h>

#include <algorithm>

#include <zstd.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ZSTD_DECODER_FAILED;
}

String EmbeddedResource::decompress() const
{
    String res;
    res.resize(uncompressed_size);

    size_t decompressed_size = ZSTD_decompress(res.data(), res.size(), compressed_data, compressed_size);

    if (ZSTD_isError(decompressed_size))
        throw Exception(ErrorCodes::ZSTD_DECODER_FAILED,
            "Cannot decompress the embedded resource {}: {}", path, ZSTD_getErrorName(decompressed_size));

    if (decompressed_size != uncompressed_size)
        throw Exception(ErrorCodes::ZSTD_DECODER_FAILED,
            "The embedded resource {} has {} bytes after decompression, expected {}", path, decompressed_size, uncompressed_size);

    return res;
}

const EmbeddedResource * findEmbeddedResource(std::span<const EmbeddedResource> resources, std::string_view path)
{
    auto it = std::ranges::lower_bound(resources, path, {}, &EmbeddedResource::path);

    if (it == resources.end() || it->path != path)
        return nullptr;

    return &*it;
}

}
