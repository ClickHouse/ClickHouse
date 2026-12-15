#include <Common/MD5.h>

#include <base/defines.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace DB
{

namespace
{

/// The sines table of RFC 1321, section 3.4: `floor(abs(sin(i + 1)) * 2^32)`.
constexpr UInt32 sines[64] = {
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
};

/// The rotation amounts of each step.
constexpr int shifts[64] = {
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
    5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
    4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
};

/// MD5 reads and writes words in little-endian order, whatever the byte order of the machine.
UInt32 loadLittleEndian(const UInt8 * p)
{
    return static_cast<UInt32>(p[0]) | (static_cast<UInt32>(p[1]) << 8) | (static_cast<UInt32>(p[2]) << 16)
        | (static_cast<UInt32>(p[3]) << 24);
}

}

/// MD5 is defined in terms of addition modulo 2^32, so the overflow of `UInt32` is intended.
NO_SANITIZE_UNSIGNED_OVERFLOW void MD5Hasher::transform(const UInt8 * block)
{
    UInt32 words[16] = {};
    for (size_t i = 0; i < 16; ++i)
        words[i] = loadLittleEndian(block + i * 4);

    UInt32 a = state[0];
    UInt32 b = state[1];
    UInt32 c = state[2];
    UInt32 d = state[3];

    for (size_t i = 0; i < 64; ++i)
    {
        UInt32 f = 0;
        size_t word = 0;
        if (i < 16)
        {
            f = (b & c) | (~b & d);
            word = i;
        }
        else if (i < 32)
        {
            f = (d & b) | (~d & c);
            word = (5 * i + 1) % 16;
        }
        else if (i < 48)
        {
            f = b ^ c ^ d;
            word = (3 * i + 5) % 16;
        }
        else
        {
            f = c ^ (b | ~d);
            word = (7 * i) % 16;
        }

        f += a + sines[i] + words[word];
        a = d;
        d = c;
        c = b;
        b += std::rotl(f, shifts[i]);
    }

    state[0] += a;
    state[1] += b;
    state[2] += c;
    state[3] += d;
}

void MD5Hasher::update(const void * data, size_t size)
{
    if (size == 0)
        return;

    const auto * in = static_cast<const UInt8 *>(data);
    size_t buffered = total_size % 64;
    total_size += size;

    if (buffered)
    {
        const size_t take = std::min(64 - buffered, size);
        memcpy(buffer + buffered, in, take);
        in += take;
        size -= take;
        buffered += take;
        if (buffered < 64)
            return;
        transform(buffer);
    }

    for (; size >= 64; in += 64, size -= 64)
        transform(in);

    if (size)
        memcpy(buffer, in, size);
}

MD5Hasher::Digest MD5Hasher::finalize()
{
    /// RFC 1321, sections 3.1 and 3.2: a single 1 bit, zero bits up to 56 bytes modulo 64, and the length in bits.
    const UInt64 size_in_bits = total_size * 8;
    const size_t buffered = total_size % 64;
    static constexpr UInt8 padding[64] = {0x80};
    update(padding, buffered < 56 ? 56 - buffered : 120 - buffered);

    UInt8 length[8] = {};
    for (size_t i = 0; i < 8; ++i)
        length[i] = static_cast<UInt8>(size_in_bits >> (i * 8));
    update(length, sizeof(length));

    Digest digest{};
    for (size_t i = 0; i < 4; ++i)
        for (size_t j = 0; j < 4; ++j)
            digest[i * 4 + j] = static_cast<UInt8>(state[i] >> (j * 8));
    return digest;
}

std::string encodeMD5(std::string_view text)
{
    MD5Hasher hasher;
    hasher.update(text);
    const auto digest = hasher.finalize();
    return std::string(reinterpret_cast<const char *>(digest.data()), digest.size());
}

}
