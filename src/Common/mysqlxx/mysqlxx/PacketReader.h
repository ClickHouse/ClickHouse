#pragma once

#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>

#include <mysqlxx/Exception.h>
#include <mysqlxx/Protocol.h>


namespace mysqlxx
{

/// Reads the fields of a payload of a packet, checking its bounds.
/// Integers are little endian. Strings are views into the payload.
class PacketReader
{
public:
    explicit PacketReader(std::string_view payload) : pos(payload.data()), end(payload.data() + payload.size()) {}

    [[nodiscard]] size_t available() const { return static_cast<size_t>(end - pos); }
    [[nodiscard]] bool empty() const { return pos == end; }

    /// The value of the next byte, which stays unread.
    [[nodiscard]] uint8_t peek() const
    {
        check(1);
        return static_cast<uint8_t>(*pos);
    }

    void skip(size_t size)
    {
        check(size);
        pos += size;
    }

    template <size_t size>
    uint64_t readInteger()
    {
        check(size);
        uint64_t res = 0;
        for (size_t i = 0; i < size; ++i)
            res |= static_cast<uint64_t>(static_cast<uint8_t>(pos[i])) << (8 * i);
        pos += size;
        return res;
    }

    uint8_t readUInt8() { return static_cast<uint8_t>(readInteger<1>()); }
    uint16_t readUInt16() { return static_cast<uint16_t>(readInteger<2>()); }
    uint32_t readUInt32() { return static_cast<uint32_t>(readInteger<4>()); }

    std::string_view readBytes(size_t size)
    {
        check(size);
        std::string_view res(pos, size);
        pos += size;
        return res;
    }

    std::string_view readRest() { return readBytes(available()); }

    /// A string which ends with a zero byte, or with the payload.
    std::string_view readNullTerminatedString()
    {
        if (empty())
            return {};

        const auto * zero = static_cast<const char *>(memchr(pos, 0, available()));
        if (!zero)
            return readRest();

        std::string_view res(pos, static_cast<size_t>(zero - pos));
        pos = zero + 1;
        return res;
    }

    /// An integer whose first byte tells how many bytes follow.
    uint64_t readLengthEncodedInteger()
    {
        const uint8_t first = readUInt8();
        if (first < 0xFB)
            return first;
        if (first == 0xFC)
            return readInteger<2>();
        if (first == 0xFD)
            return readInteger<3>();
        if (first == 0xFE)
            return readInteger<8>();
        throwMalformed();
    }

    std::string_view readLengthEncodedString()
    {
        const uint64_t size = readLengthEncodedInteger();
        if (size > available())
            throwMalformed();
        return readBytes(size);
    }

    /// A value of a row of a result set in the text protocol: a string, or nothing for NULL.
    std::optional<std::string_view> readNullableLengthEncodedString()
    {
        if (peek() == 0xFB)
        {
            ++pos;
            return std::nullopt;
        }
        return readLengthEncodedString();
    }

    [[noreturn]] static void throwMalformed() { throw Exception("Received malformed packet", CR_MALFORMED_PACKET); }

private:
    void check(size_t size) const
    {
        if (size > available())
            throwMalformed();
    }

    const char * pos;
    const char * end;
};

}
