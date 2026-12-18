#include <Processors/Formats/Impl/PCAPFileReader.h>

#include <IO/ReadBuffer.h>
#include <Common/Exception.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace
{

/// The magic numbers of the classic pcap format, as the writer has them in its own byte order.
constexpr UInt32 pcap_magic_microseconds = 0xA1B2C3D4;
constexpr UInt32 pcap_magic_nanoseconds = 0xA1B23C4D;
/// The modified format of some old patched versions of `libpcap`: the record header has eight
/// more bytes (an interface index, a protocol and a packet type).
constexpr UInt32 pcap_magic_modified = 0xA1B2CD34;

constexpr size_t pcap_file_header_size = 24;
constexpr size_t pcap_standard_record_header_size = 16;
constexpr size_t pcap_modified_record_header_size = 24;

/// The type of the Section Header Block reads the same in both byte orders.
constexpr UInt32 pcapng_section_header_block = 0x0A0D0D0A;
constexpr UInt32 pcapng_interface_description_block = 0x00000001;
constexpr UInt32 pcapng_packet_block = 0x00000002;
constexpr UInt32 pcapng_simple_packet_block = 0x00000003;
constexpr UInt32 pcapng_enhanced_packet_block = 0x00000006;
constexpr UInt32 pcapng_byte_order_magic = 0x1A2B3C4D;

/// The block type and the total length in front of the body of a block, and the total length
/// again after it.
constexpr size_t pcapng_block_header_size = 8;
constexpr size_t pcapng_block_trailer_size = 4;
/// The byte-order magic, the version and the section length.
constexpr size_t pcapng_section_header_fixed_size = 16;
/// The link type, two reserved bytes and the snapshot length.
constexpr size_t pcapng_interface_description_fixed_size = 8;

constexpr UInt16 pcapng_option_end = 0;
constexpr UInt16 pcapng_option_if_tsresol = 9;
constexpr UInt16 pcapng_option_if_tsoffset = 14;

constexpr Int64 nanoseconds_in_second = 1'000'000'000;

/// The time of a pcapng packet in nanoseconds since the Unix epoch. `ticks` is the timestamp in
/// units of `1 / resolution` of a second, `offset` is in seconds. A time that does not fit into
/// 64 bits of nanoseconds (before the year 1678 or after the year 2262) is saturated.
Int64 pcapNGTimestampToNanoseconds(UInt64 ticks, unsigned __int128 resolution, Int64 offset)
{
    /// The fraction is less than 2^64 and than the resolution, so it makes less than a second and
    /// takes less than 2^94 nanoseconds of the resolution.
    const __int128 fraction_ns = static_cast<__int128>(ticks % resolution * nanoseconds_in_second / resolution);
    /// The seconds take at most 65 bits and a second is less than 2^30 nanoseconds, so 128 bits are enough.
    const __int128 seconds = static_cast<__int128>(ticks / resolution) + offset;
    const __int128 result = seconds * nanoseconds_in_second + fraction_ns;
    return static_cast<Int64>(std::clamp<__int128>(result, std::numeric_limits<Int64>::min(), std::numeric_limits<Int64>::max()));
}

}

PCAPFileReader::PCAPFileReader(ReadBuffer & in_)
    : in(in_)
{
}

template <typename T>
T PCAPFileReader::load(const char * from) const
{
    T value = unalignedLoad<T>(from);
    if (byte_order != std::endian::native)
        value = std::byteswap(value);
    return value;
}

void PCAPFileReader::readExact(char * to, size_t size, std::string_view what)
{
    const size_t bytes_read = in.read(to, size);
    if (bytes_read != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the capture file while reading {}: {} bytes are needed, {} are left", what, size, bytes_read);
}

void PCAPFileReader::skip(size_t size, std::string_view what)
{
    const size_t bytes_skipped = in.tryIgnore(size);
    if (bytes_skipped != size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the capture file while reading {}: {} bytes are needed, {} are left", what, size, bytes_skipped);
}

std::string_view PCAPFileReader::readPacketData(size_t size)
{
    if (size == 0)
        return {};

    /// A packet is usually much smaller than the working buffer, so it is returned in place.
    if (!in.eof() && in.available() >= size)
    {
        std::string_view data(in.position(), size);
        in.position() += size;
        return data;
    }

    /// The buffer grows as the bytes arrive, so a damaged length does not allocate more than the
    /// input has.
    packet_buffer.clear();
    while (packet_buffer.size() < size)
    {
        if (in.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Unexpected end of the capture file while reading the captured bytes of a packet: {} bytes are needed, {} are left",
                size, packet_buffer.size());

        const size_t chunk_size = std::min(in.available(), size - packet_buffer.size());
        packet_buffer.insert(in.position(), in.position() + chunk_size);
        in.position() += chunk_size;
    }
    return {packet_buffer.data(), size};
}

bool PCAPFileReader::next(PCAPPacket & packet)
{
    if (container == Container::Unknown)
        readFileHeader();

    if (container == Container::Pcap)
        return readPcapPacket(packet);
    return readPcapNGPacket(packet);
}

void PCAPFileReader::readFileHeader()
{
    char magic_bytes[sizeof(UInt32)]{};
    readExact(magic_bytes, sizeof(magic_bytes), "the magic number");

    /// The magic number of a classic pcap file is written in the byte order of the writer.
    const UInt32 magic = unalignedLoadLittleEndian<UInt32>(magic_bytes);
    if (magic == pcapng_section_header_block)
    {
        container = Container::PcapNG;
        char block_header[pcapng_block_header_size]{};
        memcpy(block_header, magic_bytes, sizeof(magic_bytes));
        readExact(block_header + sizeof(magic_bytes), sizeof(block_header) - sizeof(magic_bytes), "a Section Header Block");
        readSectionHeader(block_header);
        return;
    }

    readPcapHeader(magic);
    container = Container::Pcap;
}

void PCAPFileReader::readPcapHeader(UInt32 magic)
{
    UInt32 native_magic = magic;
    byte_order = std::endian::little;
    if (magic != pcap_magic_microseconds && magic != pcap_magic_nanoseconds && magic != pcap_magic_modified)
    {
        native_magic = std::byteswap(magic);
        byte_order = std::endian::big;
    }
    if (native_magic != pcap_magic_microseconds && native_magic != pcap_magic_nanoseconds && native_magic != pcap_magic_modified)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The input is not a capture file in the pcap or pcapng format: it starts with the bytes 0x{:08x}", std::byteswap(magic));

    char header[pcap_file_header_size - sizeof(UInt32)]{};
    readExact(header, sizeof(header), "the header of the pcap file");

    /// After the magic number: the major and the minor version, the time zone and the timestamp
    /// accuracy, which are not used, the snapshot length, and the link type.
    const UInt16 version_major = load<UInt16>(header);
    const UInt16 version_minor = load<UInt16>(header + 2);
    const UInt32 link_type_and_flags = load<UInt32>(header + 16);

    /// The version has been 2.4 since 1998. Version 543.0 was written by `tcpdump` of DG/UX.
    const bool is_dgux = version_major == 543 && version_minor == 0;
    if (!((version_major == 2 && version_minor <= 4) || is_dgux))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Unsupported version {}.{} of the pcap format", version_major, version_minor);

    /// The lengths were interchanged in version 2.3, but some files of that version have the old order.
    if (is_dgux || version_minor < 3)
        pcap_lengths_order = LengthsOrder::OriginalThenCaptured;
    else if (version_minor == 3)
        pcap_lengths_order = LengthsOrder::Unknown;
    else
        pcap_lengths_order = LengthsOrder::CapturedThenOriginal;

    /// The upper 16 bits hold the length of the frame check sequence and reserved bits.
    pcap_link_type = link_type_and_flags & 0xFFFF;
    pcap_nanoseconds = native_magic == pcap_magic_nanoseconds;
    pcap_record_header_size = native_magic == pcap_magic_modified ? pcap_modified_record_header_size : pcap_standard_record_header_size;
}

bool PCAPFileReader::readPcapPacket(PCAPPacket & packet)
{
    if (in.eof())
        return false;

    char header[pcap_modified_record_header_size]{};
    readExact(header, pcap_record_header_size, "the header of a packet record");

    const UInt32 seconds = load<UInt32>(header);
    const UInt32 fraction = load<UInt32>(header + 4);
    UInt32 captured_length = load<UInt32>(header + 8);
    UInt32 original_length = load<UInt32>(header + 12);

    if (pcap_lengths_order == LengthsOrder::OriginalThenCaptured
        || (pcap_lengths_order == LengthsOrder::Unknown && captured_length > original_length))
        std::swap(captured_length, original_length);

    if (captured_length > max_captured_length)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A packet record of the pcap file has a captured length of {} bytes, which is more than the maximum of {} bytes",
            captured_length, max_captured_length);

    /// Both fields are 32-bit, so the sum is far from overflowing 64 bits.
    packet.timestamp_ns = static_cast<Int64>(seconds) * nanoseconds_in_second
        + (pcap_nanoseconds ? static_cast<Int64>(fraction) : static_cast<Int64>(fraction) * 1000);
    packet.original_length = original_length;
    packet.link_type = pcap_link_type;
    packet.data = readPacketData(captured_length);
    return true;
}

void PCAPFileReader::readSectionHeader(const char * block_header)
{
    /// The byte order of the section is known only from the byte-order magic, which follows the
    /// total length of the block.
    char fixed[pcapng_section_header_fixed_size]{};
    readExact(fixed, sizeof(fixed), "a Section Header Block");

    const UInt32 magic = unalignedLoadLittleEndian<UInt32>(fixed);
    if (magic == pcapng_byte_order_magic)
        byte_order = std::endian::little;
    else if (magic == std::byteswap(pcapng_byte_order_magic))
        byte_order = std::endian::big;
    else
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The input is not a capture file in the pcapng format: the byte-order magic of a Section Header Block is 0x{:08x}",
            std::byteswap(magic));

    const UInt32 total_length = load<UInt32>(block_header + sizeof(UInt32));
    if (total_length < pcapng_block_header_size + pcapng_section_header_fixed_size + pcapng_block_trailer_size || total_length % 4 != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "A Section Header Block of the pcapng file has an invalid length {}", total_length);

    /// A change of the minor version is compatible with the older readers.
    const UInt16 version_major = load<UInt16>(fixed + 4);
    const UInt16 version_minor = load<UInt16>(fixed + 6);
    if (version_major != 1)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Unsupported version {}.{} of the pcapng format", version_major, version_minor);

    /// The interfaces are numbered from zero in every section.
    interfaces.clear();

    setPendingBlock(
        "A Section Header Block",
        total_length - pcapng_block_header_size - pcapng_section_header_fixed_size - pcapng_block_trailer_size,
        total_length);
}

void PCAPFileReader::readInterfaceDescription(size_t body_size)
{
    if (body_size < pcapng_interface_description_fixed_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "An Interface Description Block of the pcapng file is too short: {} bytes", body_size);

    char fixed[pcapng_interface_description_fixed_size]{};
    readExact(fixed, sizeof(fixed), "an Interface Description Block");

    Interface interface;
    interface.link_type = load<UInt16>(fixed);
    interface.snapshot_length = load<UInt32>(fixed + 4);

    /// The options: a code, a length, and a value padded to four bytes.
    static constexpr size_t option_header_size = 4;
    size_t remaining = body_size - pcapng_interface_description_fixed_size;
    while (remaining != 0)
    {
        if (remaining < option_header_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "An option of an Interface Description Block of the pcapng file is cut");

        char option_header[option_header_size]{};
        readExact(option_header, sizeof(option_header), "an Interface Description Block");
        remaining -= option_header_size;

        const UInt16 code = load<UInt16>(option_header);
        const UInt16 length = load<UInt16>(option_header + 2);
        const size_t padded_length = (static_cast<size_t>(length) + 3) / 4 * 4;
        if (padded_length > remaining)
            throw Exception(ErrorCodes::INCORRECT_DATA, "An option of an Interface Description Block of the pcapng file is cut");

        if (code == pcapng_option_end)
        {
            skip(remaining, "an Interface Description Block");
            break;
        }

        if (code == pcapng_option_if_tsresol)
        {
            if (length != 1)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The if_tsresol option of an Interface Description Block of the pcapng file has a length of {} instead of 1", length);

            char value[4]{};
            readExact(value, sizeof(value), "an Interface Description Block");

            /// The resolution is a negative power of two when the most significant bit is set and a
            /// negative power of ten otherwise.
            const UInt32 resolution = static_cast<unsigned char>(value[0]);
            const UInt32 exponent = resolution & 0x7F;
            const bool is_power_of_two = (resolution & 0x80) != 0;

            /// A timestamp has 64 bits, so with more than 2^64 * 10^9 units in a second all of its
            /// units make less than a nanosecond: such a resolution is capped, which does not change
            /// any timestamp, and the offset still applies.
            static constexpr unsigned __int128 max_timestamp_resolution = static_cast<unsigned __int128>(1) << 95;
            interface.timestamp_resolution = 1;
            for (UInt32 i = 0; i < exponent && interface.timestamp_resolution < max_timestamp_resolution; ++i)
                interface.timestamp_resolution *= is_power_of_two ? 2 : 10;
            interface.timestamp_resolution = std::min(interface.timestamp_resolution, max_timestamp_resolution);
        }
        else if (code == pcapng_option_if_tsoffset)
        {
            if (length != 8)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The if_tsoffset option of an Interface Description Block of the pcapng file has a length of {} instead of 8", length);

            char value[8]{};
            readExact(value, sizeof(value), "an Interface Description Block");
            interface.timestamp_offset = load<Int64>(value);
        }
        else
            skip(padded_length, "an Interface Description Block");

        remaining -= padded_length;
    }

    interfaces.push_back(interface);
}

void PCAPFileReader::readPacketBlock(UInt32 block_type, UInt32 total_length, size_t body_size, PCAPPacket & packet)
{
    UInt32 interface_id = 0;
    UInt64 timestamp = 0;
    bool has_timestamp = true;
    UInt32 captured_length = 0;
    UInt32 original_length = 0;
    size_t fixed_size = 0;

    if (block_type == pcapng_simple_packet_block)
    {
        /// The original length only. The packet is of the first interface and has no timestamp.
        fixed_size = 4;
        if (body_size < fixed_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A Simple Packet Block of the pcapng file is too short: {} bytes", body_size);

        char fixed[4]{};
        readExact(fixed, sizeof(fixed), "a Simple Packet Block");
        original_length = load<UInt32>(fixed);
        has_timestamp = false;
    }
    else
    {
        /// The interface, the upper and the lower half of the timestamp, the captured and the
        /// original length. The obsolete Packet Block has a 16-bit interface and a 16-bit count
        /// of dropped packets in place of the 32-bit interface.
        fixed_size = 20;
        if (body_size < fixed_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A packet block of the pcapng file is too short: {} bytes", body_size);

        char fixed[20]{};
        readExact(fixed, sizeof(fixed), "a packet block");
        interface_id = block_type == pcapng_packet_block ? load<UInt16>(fixed) : load<UInt32>(fixed);
        timestamp = (static_cast<UInt64>(load<UInt32>(fixed + 4)) << 32) | load<UInt32>(fixed + 8);
        captured_length = load<UInt32>(fixed + 12);
        original_length = load<UInt32>(fixed + 16);
    }

    if (interface_id >= interfaces.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A packet of the pcapng file is of interface {}, but its section has {} Interface Description Blocks before the packet",
            interface_id, interfaces.size());
    const Interface & interface = interfaces[interface_id];

    const size_t max_data_size = body_size - fixed_size;
    if (block_type == pcapng_simple_packet_block)
    {
        /// The captured length is not stored: it is the original length cut by the snapshot length.
        captured_length = original_length;
        if (interface.snapshot_length != 0)
            captured_length = std::min(captured_length, interface.snapshot_length);
    }

    if (captured_length > max_data_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A packet block of the pcapng file has a captured length of {} bytes, but only {} bytes of data", captured_length, max_data_size);
    /// A Simple Packet Block has no options: only the padding of the packet to four bytes follows it.
    if (block_type == pcapng_simple_packet_block && max_data_size != (static_cast<size_t>(captured_length) + 3) / 4 * 4)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A Simple Packet Block of the pcapng file has {} bytes of data for a captured length of {} bytes", max_data_size, captured_length);
    if (captured_length > max_captured_length)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A packet block of the pcapng file has a captured length of {} bytes, which is more than the maximum of {} bytes",
            captured_length, max_captured_length);

    packet.timestamp_ns = has_timestamp
        ? pcapNGTimestampToNanoseconds(timestamp, interface.timestamp_resolution, interface.timestamp_offset)
        : 0;
    packet.original_length = original_length;
    packet.link_type = interface.link_type;
    packet.data = readPacketData(captured_length);

    /// The padding of the packet data and the options.
    setPendingBlock("A packet block", max_data_size - captured_length, total_length);
}

void PCAPFileReader::setPendingBlock(std::string_view name, size_t tail, UInt32 total_length)
{
    pending_block_name = name;
    pending_block_tail = tail;
    pending_block_total_length = total_length;
    has_pending_block = true;
}

void PCAPFileReader::finishPendingBlock()
{
    if (!has_pending_block)
        return;
    has_pending_block = false;

    skip(pending_block_tail, "a block");

    /// The total length of the block is repeated after its body.
    char trailer[pcapng_block_trailer_size]{};
    readExact(trailer, sizeof(trailer), "the trailer of a block");
    const UInt32 trailer_total_length = load<UInt32>(trailer);
    if (trailer_total_length != pending_block_total_length)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "{} of the pcapng file has a length of {} in its header and of {} in its trailer",
            pending_block_name, pending_block_total_length, trailer_total_length);
}

bool PCAPFileReader::readPcapNGPacket(PCAPPacket & packet)
{
    while (true)
    {
        finishPendingBlock();

        if (in.eof())
            return false;

        char block_header[pcapng_block_header_size]{};
        readExact(block_header, sizeof(block_header), "the header of a block");

        const UInt32 block_type = load<UInt32>(block_header);
        if (block_type == pcapng_section_header_block)
        {
            readSectionHeader(block_header);
            continue;
        }

        const UInt32 total_length = load<UInt32>(block_header + sizeof(UInt32));
        if (total_length < pcapng_block_header_size + pcapng_block_trailer_size || total_length % 4 != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A block of the pcapng file has an invalid length {}", total_length);
        const size_t body_size = total_length - pcapng_block_header_size - pcapng_block_trailer_size;

        if (block_type == pcapng_enhanced_packet_block || block_type == pcapng_simple_packet_block || block_type == pcapng_packet_block)
        {
            readPacketBlock(block_type, total_length, body_size, packet);
            return true;
        }

        if (block_type == pcapng_interface_description_block)
        {
            readInterfaceDescription(body_size);
            setPendingBlock("An Interface Description Block", 0, total_length);
        }
        else
        {
            /// Name resolution, statistics, secrets, custom blocks and so on.
            setPendingBlock("A block", body_size, total_length);
        }
    }
}

}
