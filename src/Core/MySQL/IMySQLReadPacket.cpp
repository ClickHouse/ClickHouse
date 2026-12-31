#include <Common/Exception.h>
#include <Core/MySQL/IMySQLReadPacket.h>
#include <IO/MySQLPacketPayloadReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>

#include <span>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_PACKET_FROM_CLIENT;
    extern const int CANNOT_READ_ALL_DATA;
}

namespace MySQLProtocol
{

void IMySQLReadPacket::readPayload(ReadBuffer & in, uint8_t & sequence_id)
{
    MySQLPacketPayloadReadBuffer payload(in, sequence_id);
    readPayloadFrom(payload);
}

void IMySQLReadPacket::readPayloadFrom(ReadBuffer & payload)
{
    payload.next();
    readPayloadImpl(payload);
    if (!payload.eof())
    {
        throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT,
                        "Packet payload is not fully read. Stopped after {} bytes, while {} bytes are in buffer.",
                        payload.count(), payload.available());
    }
}

void IMySQLReadPacket::readPayloadWithUnpacked(ReadBuffer & in)
{
    readPayloadImpl(in);
}

void LimitedReadPacket::readPayload(ReadBuffer &in, uint8_t &sequence_id)
{
    /// On the payload, not on `in`: `in` is the connection, which continues with the next packet.
    MySQLPacketPayloadReadBuffer payload(in, sequence_id);
    LimitReadBuffer limited(payload, {.read_no_more = 10000, .expect_eof = true, .excetion_hint = "too long MySQL packet."});
    readPayloadFrom(limited);
}

void LimitedReadPacket::readPayloadWithUnpacked(ReadBuffer & in)
{
    LimitReadBuffer limited(in,{.read_no_more = 10000, .expect_eof = true, .excetion_hint = "too long MySQL packet."});
    IMySQLReadPacket::readPayloadWithUnpacked(limited);
}

uint64_t readLengthEncodedNumber(ReadBuffer & buffer, UInt16 & bytes_read)
{
    char c{};
    buffer.readStrict(c);
    bytes_read = 1;
    auto cc = static_cast<uint8_t>(c);
    switch (cc)
    {
        /// NULL
        case 0xfb:
            return 0;
        case 0xfc:
        case 0xfd:
        {
            UInt16 low = 0;
            readBinaryLittleEndian(low, buffer);
            bytes_read += 2;
            if (cc == 0xfc)
                return low;
            UInt8 high = 0;
            readBinary(high, buffer);
            ++bytes_read;
            return low | (static_cast<UInt32>(high) << 16);
        }
        case 0xfe:
        {
            UInt64 value = 0;
            readBinaryLittleEndian(value, buffer);
            bytes_read += 8;
            return value;
        }
        default:
            return cc;
    }
}

uint64_t readLengthEncodedNumber(ReadBuffer & buffer)
{
    UInt16 bytes_read = 0;
    return readLengthEncodedNumber(buffer, bytes_read);
}

void readLengthEncodedString(String & s, ReadBuffer & buffer)
{
    uint64_t len = readLengthEncodedNumber(buffer);
    /// `len` is fully attacker-controlled (up to 2^64-1 via the 0xfe prefix). Grow the string in
    /// bounded chunks as bytes actually arrive instead of resizing to `len` up front, so a bogus
    /// length cannot trigger a huge pre-emptive allocation (pre-auth on the MySQL handshake path).
    s.clear();
    while (s.size() < len)
    {
        if (buffer.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all data for a length-encoded string. Expected: {}, read: {}", len, s.size());
        size_t chunk = std::min(static_cast<uint64_t>(buffer.available()), len - s.size());
        size_t old_size = s.size();
        s.resize(old_size + chunk);
        buffer.readStrict(std::span(s).subspan(old_size, chunk));
    }
}

}

}
