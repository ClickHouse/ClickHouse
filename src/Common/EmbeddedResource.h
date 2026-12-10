#pragma once

#include <base/types.h>

#include <span>
#include <string_view>


namespace DB
{

/// A file that is embedded into the binary compressed with zstd.
///
/// The headers generated at build time by `add_embedded_compressed_resources`
/// (see `cmake/embed_compressed_resources.cmake`) define arrays of these, ordered by `path`.
struct EmbeddedResource
{
    /// The path of the file relative to the directory it was taken from.
    std::string_view path;

    /// A single zstd frame. Its window is at most 8 MiB, which is the largest one that the browsers accept,
    /// so it can be sent as is to an HTTP client that accepts `Content-Encoding: zstd`.
    const unsigned char * compressed_data = nullptr;
    size_t compressed_size = 0;

    size_t uncompressed_size = 0;

    /// The media type by the file extension, for the `Content-Type` header of HTTP.
    std::string_view mime_type;

    [[nodiscard]] std::string_view compressed() const
    {
        return {reinterpret_cast<const char *>(compressed_data), compressed_size};
    }

    /// The content of the file.
    [[nodiscard]] String decompress() const;
};

/// Finds a resource by its path in an array ordered by path. Returns nullptr if there is no such resource.
const EmbeddedResource * findEmbeddedResource(std::span<const EmbeddedResource> resources, std::string_view path);

}
