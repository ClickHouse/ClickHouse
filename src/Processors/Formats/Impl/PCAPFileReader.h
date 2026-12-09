#pragma once

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <bit>
#include <string_view>

namespace DB
{

class ReadBuffer;

/// One packet record of a capture file.
struct PCAPPacket
{
    /// The capture time in nanoseconds since the Unix epoch.
    Int64 timestamp_ns = 0;
    /// The size of the packet on the wire.
    UInt32 original_length = 0;
    /// The `LINKTYPE_` value of the interface that captured the packet: it says what the captured
    /// bytes start with.
    UInt32 link_type = 0;
    /// The captured bytes. They are valid until the next call of `PCAPFileReader::next`.
    std::string_view data;
};

/// Reads the packet records of a capture file, in the classic pcap format or in the pcapng
/// format, strictly sequentially from a `ReadBuffer`. Only the container is parsed here; the
/// captured bytes are returned as they are in the file.
///
/// Classic pcap (https://www.ietf.org/archive/id/draft-ietf-opsawg-pcap-06.html): both byte
/// orders, microsecond and nanosecond timestamps, and the record header of the modified format
/// with the magic number 0xa1b2cd34.
///
/// pcapng (https://www.ietf.org/archive/id/draft-ietf-opsawg-pcapng-03.html): Enhanced Packet
/// Blocks, Simple Packet Blocks and the obsolete Packet Blocks; any number of sections, each in
/// its own byte order; any number of interfaces, each with its own link type and timestamp
/// resolution (`if_tsresol`) and offset (`if_tsoffset`). All the other blocks are skipped.
class PCAPFileReader
{
public:
    explicit PCAPFileReader(ReadBuffer & in_);

    /// Reads the next packet record. Returns false at the end of the capture.
    bool next(PCAPPacket & packet);

    /// A record or a block that claims to hold more captured bytes than this is taken for damaged.
    /// The largest packets of any link type are D-Bus messages, which are at most 128 MiB.
    static constexpr UInt32 max_captured_length = 128 * 1024 * 1024;

private:
    enum class Container : UInt8
    {
        Unknown,
        Pcap,
        PcapNG,
    };

    /// An interface of the current pcapng section.
    struct Interface
    {
        UInt32 link_type = 0;
        /// The snapshot length; zero means no limit.
        UInt32 snapshot_length = 0;
        /// The number of timestamp units in a second, capped (see `readInterfaceDescription`).
        unsigned __int128 timestamp_resolution = 1'000'000;
        /// Seconds to add to the timestamps.
        Int64 timestamp_offset = 0;
    };

    ReadBuffer & in;
    Container container = Container::Unknown;
    /// The byte order of a classic pcap file or of the current pcapng section.
    std::endian byte_order = std::endian::little;

    /// Classic pcap.
    UInt32 pcap_link_type = 0;
    size_t pcap_record_header_size = 0;
    bool pcap_nanoseconds = false;
    enum class LengthsOrder : UInt8
    {
        CapturedThenOriginal,
        OriginalThenCaptured,
        /// Version 2.3 has both orders in the wild.
        Unknown,
    };
    LengthsOrder pcap_lengths_order = LengthsOrder::CapturedThenOriginal;

    /// pcapng.
    VectorWithMemoryTracking<Interface> interfaces;
    /// The rest of the block of the packet returned by the previous call of `next`: the bytes
    /// after the packet data (padding and options) and the total length that the trailer of the
    /// block has to repeat. The packet data can point into the working buffer of `in`, so the
    /// rest of the block is read only when the next packet is requested.
    size_t pending_block_tail = 0;
    UInt32 pending_block_total_length = 0;
    /// What the block is, for the error messages, for example "A packet block".
    std::string_view pending_block_name;
    bool has_pending_block = false;

    /// Holds the bytes of a packet that is not contiguous in the working buffer of `in`.
    PaddedPODArray<char> packet_buffer;

    void readFileHeader();
    void readPcapHeader(UInt32 magic);
    bool readPcapPacket(PCAPPacket & packet);

    void readSectionHeader(const char * block_header);
    void readInterfaceDescription(size_t body_size);
    void readPacketBlock(UInt32 block_type, UInt32 total_length, size_t body_size, PCAPPacket & packet);
    void setPendingBlock(std::string_view name, size_t tail, UInt32 total_length);
    void finishPendingBlock();
    bool readPcapNGPacket(PCAPPacket & packet);

    template <typename T>
    T load(const char * from) const;

    void readExact(char * to, size_t size, std::string_view what);
    void skip(size_t size, std::string_view what);
    std::string_view readPacketData(size_t size);
};

}
