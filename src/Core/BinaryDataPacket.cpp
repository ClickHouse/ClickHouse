#include <Core/BinaryDataPacket.h>

#include <Core/ProtocolDefines.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/formatReadable.h>

#include <city.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int TOO_LARGE_STRING_SIZE;
}

void writeBinaryDataPacketBody(std::string_view data, WriteBuffer & out)
{
    const auto checksum = CityHash_v1_0_2::CityHash128(data.data(), data.size());

    writeVarUInt(data.size(), out);
    writeBinaryLittleEndian(checksum.low64, out);
    writeBinaryLittleEndian(checksum.high64, out);
    out.write(data.data(), data.size());
}

void readBinaryDataPacketBody(String & data, ReadBuffer & in)
{
    UInt64 size = 0;
    readVarUInt(size, in);

    if (size > DBMS_MAX_BINARY_DATA_PACKET_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large chunk of binary data: {}, the maximum is {}",
            ReadableSize(size),
            ReadableSize(DBMS_MAX_BINARY_DATA_PACKET_SIZE));

    CityHash_v1_0_2::uint128 expected_checksum;
    readBinaryLittleEndian(expected_checksum.low64, in);
    readBinaryLittleEndian(expected_checksum.high64, in);

    data.resize(size);
    in.readStrict(data.data(), size);

    const auto checksum = CityHash_v1_0_2::CityHash128(data.data(), data.size());
    if (checksum != expected_checksum)
        throw Exception(
            ErrorCodes::CHECKSUM_DOESNT_MATCH,
            "Checksum doesn't match for a chunk of binary data of {} bytes: the data was damaged on the way",
            size);
}

}
