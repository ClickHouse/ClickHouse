#pragma once

/// The part of the API of Google's library `crc32c` that `google-cloud-cpp` uses. It is implemented with
/// `DB::Deflate::crc32c` of `src/IO/Deflate`, so that there is one implementation of CRC32C in ClickHouse.

#include <cstddef>
#include <cstdint>

namespace crc32c
{

/// Extends `crc` with the CRC32C of `count` bytes at `data`.
uint32_t Extend(uint32_t crc, const uint8_t * data, size_t count);

}
