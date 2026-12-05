#pragma once

#include <base/types.h>

#include <array>
#include <string>
#include <string_view>


namespace DB
{

/// MD5, as RFC 1321 defines it. It does not depend on OpenSSL.
/// MD5 is not a secure hash: use it only for non-cryptographic purposes, where MD5 itself is required,
/// such as stable identifiers derived from names and integrity headers that protocols require (`Content-MD5`).
class MD5Hasher
{
public:
    static constexpr size_t DIGEST_SIZE = 16;
    using Digest = std::array<UInt8, DIGEST_SIZE>;

    void update(const void * data, size_t size);
    void update(std::string_view data) { update(data.data(), data.size()); }

    /// Returns the digest. The object must not be used after that.
    Digest finalize();

private:
    void transform(const UInt8 * block);

    UInt32 state[4] = {0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476};
    /// The number of bytes passed to `update` so far.
    UInt64 total_size = 0;
    /// The bytes of the current 64-byte block that have not been processed yet.
    UInt8 buffer[64] = {};
};

/// Returns the MD5 digest of `text`, 16 bytes long.
std::string encodeMD5(std::string_view text);

}
