#include <Common/ULID.h>

#include <Common/randomSeed.h>
#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <ctime>


namespace DB::ULID
{

namespace
{

constexpr char alphabet[] = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// A digit, or -1 for a character outside of the alphabet.
constexpr std::array<Int8, 256> makeDecodeTable()
{
    std::array<Int8, 256> table{};
    table.fill(-1);
    for (Int8 i = 0; i < 32; ++i)
    {
        auto c = static_cast<UInt8>(alphabet[i]);
        table[c] = i;
        if (c >= 'A' && c <= 'Z')
            table[c - 'A' + 'a'] = i;
    }
    table['I'] = table['i'] = 1;
    table['L'] = table['l'] = 1;
    table['O'] = table['o'] = 0;
    return table;
}

constexpr auto decode_table = makeDecodeTable();

UInt64 nowMilliseconds()
{
#if defined(OS_LINUX)
    /// It has a resolution of 1 ms or better, which is enough here, and it is much cheaper than `CLOCK_REALTIME`.
    timespec ts{};
    clock_gettime(CLOCK_REALTIME_COARSE, &ts);
    return static_cast<UInt64>(ts.tv_sec) * 1000 + static_cast<UInt64>(ts.tv_nsec) / 1000000;
#else
    return static_cast<UInt64>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
#endif
}

/// Two characters for every 10-bit value.
constexpr std::array<std::array<char, 2>, 1024> makePairTable()
{
    std::array<std::array<char, 2>, 1024> table{};
    for (size_t i = 0; i < 1024; ++i)
        table[i] = {alphabet[i >> 5], alphabet[i & 31]};
    return table;
}

constexpr auto pair_table = makePairTable();

/// Writes `count` characters for the low `5 * count` bits of `value`, the most significant first.
template <size_t count>
void encodeBits(UInt64 value, char * out)
{
    if constexpr (count % 2)
    {
        out[0] = alphabet[(value >> (5 * (count - 1))) & 31];
        ++out;
    }
    for (size_t i = 0; i < count / 2; ++i)
        memcpy(out + 2 * i, pair_table[(value >> (10 * (count / 2 - 1 - i))) & 1023].data(), 2);
}

void encodeWords(UInt64 high, UInt64 low, char * out)
{
    /// 26 characters hold 130 bits: the first 13 take the top 63 bits, the 14th takes bits 60 to 64,
    /// and the last 12 take the low 60 bits.
    encodeBits<13>(high >> 1, out);
    out[13] = alphabet[((high & 1) << 4) | (low >> 60)];
    encodeBits<12>(low, out + 14);
}

}

void encode(const Binary & ulid, char * out)
{
    encodeWords(unalignedLoadBigEndian<UInt64>(ulid.data()), unalignedLoadBigEndian<UInt64>(ulid.data() + 8), out);
}

bool decode(const char * in, Binary & ulid)
{
    /// Any character outside of the alphabet makes `invalid` negative.
    Int8 first = decode_table[static_cast<UInt8>(in[0])];
    Int8 invalid = first;
    unsigned __int128 value = static_cast<UInt8>(first);
    for (size_t i = 1; i < TEXT_LENGTH; ++i)
    {
        Int8 digit = decode_table[static_cast<UInt8>(in[i])];
        invalid |= digit;
        value = (value << 5) | static_cast<UInt8>(digit);
    }

    if (invalid < 0 || first > 7)
        return false;

    unalignedStoreBigEndian<UInt64>(ulid.data(), static_cast<UInt64>(value >> 64));
    unalignedStoreBigEndian<UInt64>(ulid.data() + 8, static_cast<UInt64>(value));
    return true;
}

Generator::Generator()
    : rng(randomSeed())
{
}

void Generator::next(UInt64 timestamp_ms)
{
    if (timestamp_ms == last_timestamp_ms)
    {
        /// Increment the 80-bit random part. Its overflow is not handled: it is too unlikely to happen.
        ++low;
        if (low == 0)
            high = (high & ~UInt64(0xFFFF)) | ((high + 1) & 0xFFFF);
    }
    else
    {
        last_timestamp_ms = timestamp_ms;
        high = (timestamp_ms << 16) | (rng() & 0xFFFF);
        low = rng();
    }
}

void Generator::generate(std::span<UInt8> output)
{
    chassert(output.size() % TEXT_LENGTH == 0);
    const size_t count = output.size() / TEXT_LENGTH;
    auto * out = reinterpret_cast<char *>(output.data());

    for (size_t i = 0; i < count; i += clock_read_interval)
    {
        UInt64 timestamp_ms = nowMilliseconds();
        size_t end = std::min(count, i + clock_read_interval);
        for (size_t j = i; j < end; ++j)
        {
            next(timestamp_ms);
            encodeWords(high, low, out + j * TEXT_LENGTH);
        }
    }
}

}
