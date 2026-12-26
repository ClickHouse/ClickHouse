#include <crc32c/crc32c.h>

#include <IO/Deflate/Checksums.h>

uint32_t crc32c::Extend(uint32_t crc, const uint8_t * data, size_t count)
{
    return DB::Deflate::crc32c(crc, data, count);
}
