#include <Common/ULID.h>

#include <Common/thread_local_rng.h>

#include <chrono>
#include <ctime>


namespace DB::ULID
{

namespace
{

constexpr char alphabet[] = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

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

}

void encode(const Binary & ulid, char * out)
{
    unsigned __int128 value = 0;
    for (UInt8 byte : ulid)
        value = (value << 8) | byte;

    /// 26 characters hold 130 bits, so the first one holds only the 3 most significant bits.
    for (size_t i = 0; i < TEXT_LENGTH; ++i)
        out[i] = alphabet[static_cast<size_t>(value >> (5 * (TEXT_LENGTH - 1 - i))) & 31];
}

bool decode(const char * in, Binary & ulid)
{
    unsigned __int128 value = 0;
    for (size_t i = 0; i < TEXT_LENGTH; ++i)
    {
        Int8 digit = decode_table[static_cast<UInt8>(in[i])];
        if (digit < 0 || (i == 0 && digit > 7))
            return false;
        value = (value << 5) | static_cast<UInt8>(digit);
    }

    for (size_t i = BINARY_LENGTH; i > 0; --i)
    {
        ulid[i - 1] = static_cast<UInt8>(value);
        value >>= 8;
    }
    return true;
}

void Generator::generate(char * out)
{
    UInt64 timestamp_ms = nowMilliseconds();

    if (timestamp_ms == last_timestamp_ms)
    {
        /// Increment the 80-bit random part. Its overflow is not handled: it is too unlikely to happen.
        for (size_t i = BINARY_LENGTH - 1; i >= 6; --i)
            if (++last[i])
                break;
    }
    else
    {
        last_timestamp_ms = timestamp_ms;
        for (size_t i = 0; i < 6; ++i)
            last[i] = static_cast<UInt8>(timestamp_ms >> (8 * (5 - i)));

        UInt64 random_high = thread_local_rng();
        UInt64 random_low = thread_local_rng();
        for (size_t i = 0; i < 2; ++i)
            last[6 + i] = static_cast<UInt8>(random_high >> (8 * (1 - i)));
        for (size_t i = 0; i < 8; ++i)
            last[8 + i] = static_cast<UInt8>(random_low >> (8 * (7 - i)));
    }

    encode(last, out);
}

}
