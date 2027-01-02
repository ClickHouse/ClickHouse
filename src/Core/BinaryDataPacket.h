#pragma once

#include <base/types.h>

#include <string_view>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// The body of a `BinaryData` packet of the native protocol (`Protocol::Server::BinaryData`): a chunk of opaque
/// binary data with its size and checksum.
///
///     VarUInt size
///     UInt128 checksum    CityHash128 (the version 1.0.2, as in the compressed blocks) of the data,
///                         the low 64 bits and then the high 64 bits, each little endian
///     size bytes of data
///
/// What the chunks mean together is known from the query they answer. See `BackupStreamFormat.h` for the stream
/// that `BACKUP ... TO Client` sends.

/// Writes the body of the packet. The packet type is written by the caller.
void writeBinaryDataPacketBody(std::string_view data, WriteBuffer & out);

/// Reads the body of the packet and verifies the checksum.
/// Throws `TOO_LARGE_STRING_SIZE` if the chunk is larger than `DBMS_MAX_BINARY_DATA_PACKET_SIZE`
/// and `CHECKSUM_DOESNT_MATCH` if the data was damaged on the way.
void readBinaryDataPacketBody(String & data, ReadBuffer & in);

}
