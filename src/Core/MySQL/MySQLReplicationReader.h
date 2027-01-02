#pragma once

#include <cstring>
#include <string_view>

#include <base/types.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

/** Reads the fields of the MySQL replication protocol from a piece of memory with a check of the bounds on every read.
  *
  * Everything that is read from the binary log is parsed through this class, and always from a buffer which holds
  * exactly one unit (an event, a row, a value): a field which does not fit is an error of the format, and it must
  * never turn into a read of the bytes of the next unit.
  */
class PayloadReader
{
public:
    PayloadReader() = default;
    explicit PayloadReader(std::string_view data) : pos(data.data()), end(data.data() + data.size()) {}

    [[nodiscard]] size_t available() const { return end - pos; }
    [[nodiscard]] bool eof() const { return pos == end; }
    [[nodiscard]] const char * position() const { return pos; }

    void skip(size_t size)
    {
        check(size);
        pos += size;
    }

    std::string_view readBytes(size_t size)
    {
        check(size);
        std::string_view res(pos, size);
        pos += size;
        return res;
    }

    std::string_view readRest()
    {
        std::string_view res(pos, end - pos);
        pos = end;
        return res;
    }

    [[nodiscard]] std::string_view peekRest() const { return {pos, static_cast<size_t>(end - pos)}; }

    UInt8 readUInt8()
    {
        check(1);
        const UInt8 res = static_cast<UInt8>(*pos);
        ++pos;
        return res;
    }

    /// Little endian, `size` is from 1 to 8.
    UInt64 readUInt(size_t size)
    {
        checkSizeOfInteger(size);
        check(size);
        UInt64 res = 0;
        for (size_t i = 0; i < size; ++i)
            res |= static_cast<UInt64>(static_cast<UInt8>(pos[i])) << (8 * i);
        pos += size;
        return res;
    }

    /// Big endian, `size` is from 1 to 8.
    UInt64 readUIntBigEndian(size_t size)
    {
        checkSizeOfInteger(size);
        check(size);
        UInt64 res = 0;
        for (size_t i = 0; i < size; ++i)
            res = (res << 8) | static_cast<UInt8>(pos[i]);
        pos += size;
        return res;
    }

    UInt16 readUInt16() { return static_cast<UInt16>(readUInt(2)); }
    UInt32 readUInt32() { return static_cast<UInt32>(readUInt(4)); }
    UInt64 readUInt64() { return readUInt(8); }

    /// The "length-encoded integer" of the MySQL protocol.
    UInt64 readLengthEncodedInt()
    {
        UInt8 first = readUInt8();
        if (first < 251)
            return first;
        if (first == 252)
            return readUInt(2);
        if (first == 253)
            return readUInt(3);
        if (first == 254)
            return readUInt(8);
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid length-encoded integer in the MySQL replication stream");
    }

    /// A string up to the zero byte, which is consumed.
    std::string_view readNullTerminated()
    {
        const void * zero = memchr(pos, 0, end - pos);
        if (!zero)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Unterminated string in the MySQL replication stream");
        std::string_view res(pos, static_cast<const char *>(zero) - pos);
        pos = static_cast<const char *>(zero) + 1;
        return res;
    }

    /// The variable-length unsigned integer of the serialization library of MySQL (used since MySQL 8.3):
    /// the number of the trailing one bits of the first byte is the number of the bytes which follow.
    UInt64 readSerializedUInt()
    {
        UInt8 first = readUInt8();
        size_t extra_bytes = 0;
        while (extra_bytes < 8 && (first & (1U << extra_bytes)))
            ++extra_bytes;

        if (extra_bytes == 8)
            return readUInt(8);

        /// The first byte holds the low `7 - extra_bytes` bits of the value.
        UInt64 res = first >> (extra_bytes + 1);
        UInt64 rest = extra_bytes ? readUInt(extra_bytes) : 0;
        return res | (rest << (7 - extra_bytes));
    }

    /// The signed variant: the sign is in the lowest bit.
    Int64 readSerializedInt()
    {
        const UInt64 value = readSerializedUInt();
        const UInt64 magnitude = value >> 1;
        return static_cast<Int64>((value & 1) ? ~magnitude : magnitude);
    }

private:
    /// The width of an integer can be a number which the binary log tells (in the parameters of a column).
    static void checkSizeOfInteger(size_t size)
    {
        if (size > sizeof(UInt64))
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Invalid size of an integer in the MySQL replication stream: {} bytes", size);
    }

    void check(size_t size) const
    {
        if (size > static_cast<size_t>(end - pos))
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Unexpected end of data in the MySQL replication stream: {} bytes are needed, {} bytes are available", size, end - pos);
    }

    const char * pos = nullptr;
    const char * end = nullptr;
};

}

}
