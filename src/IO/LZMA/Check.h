#pragma once

#include <IO/LZMA/LZMA.h>


/// Integrity checks of the `.xz` format: CRC32 (IEEE 802.3), CRC64 (ECMA-182), SHA-256.
namespace DB::LZMA
{

/// The functions take the previous value to continue the calculation; the initial value is zero.
UInt32 crc32(const UInt8 * data, size_t size, UInt32 crc = 0);
UInt64 crc64(const UInt8 * data, size_t size, UInt64 crc = 0);

class SHA256
{
public:
    static constexpr size_t DIGEST_SIZE = 32;

    SHA256() { reset(); }

    void reset();
    void update(const UInt8 * data, size_t size);
    void finish(UInt8 * digest);

private:
    UInt32 state[8]{};
    UInt64 total_size = 0;
    UInt8 block[64]{};
};

/// The check of the uncompressed data of a block.
class Check
{
public:
    static constexpr size_t MAX_SIZE = 64;
    static constexpr UInt8 MAX_ID = 15;

    /// The size of the check value in the container, for any identifier, even if it is not supported.
    static size_t size(UInt8 id);
    static bool isSupported(UInt8 id);

    void init(UInt8 id_);
    void update(const UInt8 * data, size_t size);
    /// Writes the value in the form it is stored in the container. Nothing is written for unsupported types.
    void finish(UInt8 * out);

private:
    UInt8 id = 0;
    UInt32 crc32_value = 0;
    UInt64 crc64_value = 0;
    SHA256 sha256;
};

}
