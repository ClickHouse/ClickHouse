#include <Processors/Formats/Impl/PCAPBlockInputFormat.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/Impl/PCAPPacketDissector.h>

#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int THERE_IS_NO_COLUMN;
}

enum PcapColumn
{
    COL_NUMBER,
    COL_TIMESTAMP,
    COL_CAPTURE_LENGTH,
    COL_ORIGINAL_LENGTH,
    COL_LINK_TYPE,
    COL_PROTOCOLS,

    COL_ETH_SRC,
    COL_ETH_DST,
    COL_ETH_TYPE,
    COL_VLAN_ID,

    COL_IP_VERSION,
    COL_SRC_ADDR,
    COL_DST_ADDR,
    COL_IP_PROTOCOL,
    COL_IP_TTL,

    COL_SRC_PORT,
    COL_DST_PORT,

    COL_TCP_FLAGS,
    COL_TCP_SEQ,
    COL_TCP_ACK,

    COL_PAYLOAD_LENGTH,
    COL_PAYLOAD,
    COL_RAW,

    COL_COUNT,
};

static DataTypePtr nullable(DataTypePtr t)
{
    return make_intrusive<DataTypeNullable>(std::move(t));
}

static DataTypePtr lowCardinalityString()
{
    return make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
}

static NamesAndTypesList getHeaderForPCAP()
{
    NamesAndTypes cols(COL_COUNT);
    cols[COL_NUMBER] = {"number", make_intrusive<DataTypeUInt64>()};
    /// Nanosecond precision covers both microsecond and nanosecond captures.
    cols[COL_TIMESTAMP] = {"timestamp", make_intrusive<DataTypeDateTime64>(9)};
    cols[COL_CAPTURE_LENGTH] = {"capture_length", make_intrusive<DataTypeUInt32>()};
    cols[COL_ORIGINAL_LENGTH] = {"original_length", make_intrusive<DataTypeUInt32>()};
    cols[COL_LINK_TYPE] = {"link_type", lowCardinalityString()};
    cols[COL_PROTOCOLS] = {"protocols", make_intrusive<DataTypeArray>(lowCardinalityString())};

    cols[COL_ETH_SRC] = {"eth_src", nullable(make_intrusive<DataTypeString>())};
    cols[COL_ETH_DST] = {"eth_dst", nullable(make_intrusive<DataTypeString>())};
    cols[COL_ETH_TYPE] = {"eth_type", lowCardinalityString()};
    cols[COL_VLAN_ID] = {"vlan_id", nullable(make_intrusive<DataTypeUInt16>())};

    cols[COL_IP_VERSION] = {"ip_version", nullable(make_intrusive<DataTypeUInt8>())};
    cols[COL_SRC_ADDR] = {"src_addr", nullable(make_intrusive<DataTypeIPv6>())};
    cols[COL_DST_ADDR] = {"dst_addr", nullable(make_intrusive<DataTypeIPv6>())};
    cols[COL_IP_PROTOCOL] = {"ip_protocol", lowCardinalityString()};
    cols[COL_IP_TTL] = {"ip_ttl", nullable(make_intrusive<DataTypeUInt16>())};

    cols[COL_SRC_PORT] = {"src_port", nullable(make_intrusive<DataTypeUInt16>())};
    cols[COL_DST_PORT] = {"dst_port", nullable(make_intrusive<DataTypeUInt16>())};

    cols[COL_TCP_FLAGS] = {"tcp_flags", nullable(make_intrusive<DataTypeString>())};
    cols[COL_TCP_SEQ] = {"tcp_seq", nullable(make_intrusive<DataTypeUInt32>())};
    cols[COL_TCP_ACK] = {"tcp_ack", nullable(make_intrusive<DataTypeUInt32>())};

    cols[COL_PAYLOAD_LENGTH] = {"payload_length", make_intrusive<DataTypeUInt32>()};
    cols[COL_PAYLOAD] = {"payload", make_intrusive<DataTypeString>()};
    cols[COL_RAW] = {"raw", make_intrusive<DataTypeString>()};

    return NamesAndTypesList(cols.begin(), cols.end());
}

/// A process-wide immutable lookup table, so memory tracking is not needed for it.
using ColumnNameToIdx = std::unordered_map<std::string, size_t>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS

static const ColumnNameToIdx & getColumnNameToIdx()
{
    static const ColumnNameToIdx name_to_idx = []
    {
        ColumnNameToIdx result;
        size_t i = 0;
        for (const auto & c : getHeaderForPCAP())
        {
            result.emplace(c.name, i);
            ++i;
        }
        return result;
    }();
    return name_to_idx;
}

static const DataTypes & getColumnTypes()
{
    static const DataTypes types = getHeaderForPCAP().getTypes();
    return types;
}

/// The PCAP format has a fixed set of columns, so a name that is not one of them can not be read.
static size_t getColumnIdx(const std::string & name)
{
    const auto & name_to_idx = getColumnNameToIdx();
    auto it = name_to_idx.find(name);
    if (it == name_to_idx.end())
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", name);
    return it->second;
}
PCAPBlockInputFormat::PCAPBlockInputFormat(
    ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_, size_t max_block_size_rows_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , max_block_size_rows(max_block_size_rows_)
    , block_missing_values(getPort().getHeader().columns())
{
    for (const std::string & name : getPort().getHeader().getNames())
        getColumnIdx(name);
}

namespace
{

/// Inserts a MAC address, six bytes, as `66:77:88:99:aa:bb`.
void insertMACAddress(ColumnString & column, const char * address)
{
    static constexpr size_t address_size = 6;
    static constexpr char digits[] = "0123456789abcdef";

    char text[address_size * 3];
    for (size_t i = 0; i < address_size; ++i)
    {
        const auto byte = static_cast<unsigned char>(address[i]);
        text[i * 3] = digits[byte >> 4];
        text[i * 3 + 1] = digits[byte & 0x0F];
        text[i * 3 + 2] = ':';
    }
    column.insertData(text, sizeof(text) - 1);
}

/// Inserts the names of the flags of a TCP header, separated by commas, for example `SYN,ACK`.
void insertTCPFlags(ColumnString & column, UInt8 flags)
{
    static constexpr std::array<std::pair<UInt8, std::string_view>, 8> names{{
        {0x02, "SYN"},
        {0x10, "ACK"},
        {0x01, "FIN"},
        {0x04, "RST"},
        {0x08, "PSH"},
        {0x20, "URG"},
        {0x40, "ECE"},
        {0x80, "CWR"},
    }};

    /// Eight names of three characters and seven commas.
    char text[8 * 3 + 7];
    size_t size = 0;
    for (const auto & [flag, name] : names)
    {
        if ((flags & flag) == 0)
            continue;
        if (size != 0)
        {
            text[size] = ',';
            ++size;
        }
        memcpy(text + size, name.data(), name.size());
        size += name.size();
    }
    column.insertData(text, size);
}

/// Makes an `IPv6` value from the address of an IP header: the 16 bytes of an IPv6 address, or
/// the four bytes of an IPv4 address mapped to IPv6 (`::ffff:a.b.c.d`).
IPv6 makeIPv6(UInt8 ip_version, const char * address)
{
    IPv6 result{};
    auto * bytes = reinterpret_cast<char *>(&result.toUnderType());
    if (ip_version == 4)
    {
        bytes[10] = '\xff';
        bytes[11] = '\xff';
        memcpy(bytes + 12, address, 4);
    }
    else
        memcpy(bytes, address, 16);
    return result;
}

}

Chunk PCAPBlockInputFormat::read()
{
    block_missing_values.clear();
    if (!reader)
        reader.emplace(*in);

    const auto & header = getPort().getHeader();
    std::array<bool, COL_COUNT> need{};
    for (const std::string & name : header.getNames())
        need[getColumnIdx(name)] = true;

    /// The container metadata and `raw` are taken from the record as is; only the other columns
    /// need the packet to be dissected.
    bool need_dissection = false;
    for (size_t idx = 0; idx < COL_COUNT; ++idx)
        if (need[idx] && idx != COL_NUMBER && idx != COL_TIMESTAMP && idx != COL_CAPTURE_LENGTH
            && idx != COL_ORIGINAL_LENGTH && idx != COL_RAW)
            need_dissection = true;

    /// LowCardinality(String) columns are built directly via insertData.
    static const auto lc_string_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    auto make_lc = [] { return lc_string_type->createColumn(); };

    auto col_number = ColumnUInt64::create();
    auto col_timestamp = ColumnDateTime64::create(0, 9);
    auto col_capture_length = ColumnUInt32::create();
    auto col_original_length = ColumnUInt32::create();
    auto col_link_type = make_lc();

    auto col_protocols_data = make_lc();
    auto col_protocols_offsets = ColumnArray::ColumnOffsets::create();

    auto make_nullable_string = [] { return std::make_pair(ColumnString::create(), ColumnUInt8::create()); };
    auto [col_eth_src, col_eth_src_null] = make_nullable_string();
    auto [col_eth_dst, col_eth_dst_null] = make_nullable_string();
    auto col_eth_type = make_lc();
    auto col_vlan_id = ColumnUInt16::create();
    auto col_vlan_id_null = ColumnUInt8::create();

    auto col_ip_version = ColumnUInt8::create();
    auto col_ip_version_null = ColumnUInt8::create();
    auto col_src_addr = ColumnIPv6::create();
    auto col_src_addr_null = ColumnUInt8::create();
    auto col_dst_addr = ColumnIPv6::create();
    auto col_dst_addr_null = ColumnUInt8::create();
    auto col_ip_protocol = make_lc();
    auto col_ip_ttl = ColumnUInt16::create();
    auto col_ip_ttl_null = ColumnUInt8::create();

    auto col_src_port = ColumnUInt16::create();
    auto col_src_port_null = ColumnUInt8::create();
    auto col_dst_port = ColumnUInt16::create();
    auto col_dst_port_null = ColumnUInt8::create();

    auto [col_tcp_flags, col_tcp_flags_null] = make_nullable_string();
    auto col_tcp_seq = ColumnUInt32::create();
    auto col_tcp_seq_null = ColumnUInt8::create();
    auto col_tcp_ack = ColumnUInt32::create();
    auto col_tcp_ack_null = ColumnUInt8::create();

    auto col_payload_length = ColumnUInt32::create();
    auto col_payload = ColumnString::create();
    auto col_raw = ColumnString::create();

    /// A row can carry the whole packet in `raw` (and most of it again in `payload`), so the
    /// block is bounded by the packet bytes it stores as well as by the number of rows. The byte
    /// budget counts the captured bytes of every packet when `raw` is materialized, plus the
    /// payload bytes copied into `payload` when it is materialized. Reads of metadata columns only
    /// are bounded by rows alone. The row budget of the query (`max_block_size`) caps the
    /// `PCAP`-specific one.
    size_t max_rows = format_settings.pcap.max_block_size;
    if (max_block_size_rows != 0)
        max_rows = std::min(max_rows, max_block_size_rows);
    const size_t max_bytes = format_settings.pcap.prefer_block_bytes;

    size_t num_rows = 0;
    size_t bytes_read = 0;
    size_t block_bytes = 0;

    PCAPPacket packet;
    while (num_rows < max_rows && (max_bytes == 0 || block_bytes < max_bytes))
    {
        if (is_stopped)
            break;

        if (!reader->next(packet))
            break;

        ++num_rows;
        ++packet_number;

        bytes_read += packet.data.size();

        if (need[COL_NUMBER])
            col_number->insertValue(packet_number);
        if (need[COL_TIMESTAMP])
            col_timestamp->insertValue(packet.timestamp_ns);
        if (need[COL_CAPTURE_LENGTH])
            col_capture_length->insertValue(static_cast<UInt32>(packet.data.size()));
        if (need[COL_ORIGINAL_LENGTH])
            col_original_length->insertValue(packet.original_length);

        if (need[COL_RAW])
        {
            col_raw->insertData(packet.data.data(), packet.data.size());
            block_bytes += packet.data.size();
        }

        /// The columns above are taken from the record header and the captured bytes as they are,
        /// so the packet is dissected only when a decoded column is requested.
        if (!need_dissection)
            continue;

        const PCAPDissectedPacket dissected = dissectPCAPPacket(packet.link_type, packet.data, packet.original_length);

        if (need[COL_LINK_TYPE])
            col_link_type->insertData(dissected.link_type.data(), dissected.link_type.size());

        if (need[COL_PROTOCOLS])
        {
            for (size_t i = 0; i < dissected.num_protocols; ++i)
                col_protocols_data->insertData(dissected.protocols[i].data(), dissected.protocols[i].size());
            col_protocols_offsets->insertValue(col_protocols_data->size());
        }

        auto insert_mac_address = [](ColumnString & column, ColumnUInt8 & null_map, const char * address)
        {
            if (address)
                insertMACAddress(column, address);
            else
                column.insertDefault();
            null_map.insertValue(address == nullptr);
        };
        if (need[COL_ETH_SRC])
            insert_mac_address(*col_eth_src, *col_eth_src_null, dissected.eth_src);
        if (need[COL_ETH_DST])
            insert_mac_address(*col_eth_dst, *col_eth_dst_null, dissected.eth_dst);
        if (need[COL_ETH_TYPE])
            col_eth_type->insertData(dissected.eth_type.data(), dissected.eth_type.size());

        if (need[COL_VLAN_ID])
        {
            col_vlan_id->insertValue(dissected.vlan_id.value_or(0));
            col_vlan_id_null->insertValue(!dissected.vlan_id);
        }

        if (need[COL_IP_VERSION])
        {
            col_ip_version->insertValue(dissected.ip_version);
            col_ip_version_null->insertValue(dissected.ip_version == 0);
        }

        auto insert_address = [&](ColumnIPv6 & column, ColumnUInt8 & null_map, const char * address)
        {
            column.insertValue(address ? makeIPv6(dissected.ip_version, address) : IPv6{});
            null_map.insertValue(address == nullptr);
        };
        if (need[COL_SRC_ADDR])
            insert_address(*col_src_addr, *col_src_addr_null, dissected.src_addr);
        if (need[COL_DST_ADDR])
            insert_address(*col_dst_addr, *col_dst_addr_null, dissected.dst_addr);

        if (need[COL_IP_PROTOCOL])
        {
            const std::string_view name = dissected.ip_protocol ? getPCAPIPProtocolName(*dissected.ip_protocol) : std::string_view{};
            col_ip_protocol->insertData(name.data(), name.size());
        }

        if (need[COL_IP_TTL])
        {
            col_ip_ttl->insertValue(dissected.ip_ttl.value_or(0));
            col_ip_ttl_null->insertValue(!dissected.ip_ttl);
        }

        if (need[COL_SRC_PORT])
        {
            col_src_port->insertValue(dissected.src_port);
            col_src_port_null->insertValue(!dissected.has_ports);
        }
        if (need[COL_DST_PORT])
        {
            col_dst_port->insertValue(dissected.dst_port);
            col_dst_port_null->insertValue(!dissected.has_ports);
        }

        if (need[COL_TCP_FLAGS])
        {
            if (dissected.has_tcp)
                insertTCPFlags(*col_tcp_flags, dissected.tcp_flags);
            else
                col_tcp_flags->insertDefault();
            col_tcp_flags_null->insertValue(!dissected.has_tcp);
        }
        if (need[COL_TCP_SEQ])
        {
            col_tcp_seq->insertValue(dissected.tcp_seq);
            col_tcp_seq_null->insertValue(!dissected.has_tcp);
        }
        if (need[COL_TCP_ACK])
        {
            col_tcp_ack->insertValue(dissected.tcp_ack);
            col_tcp_ack_null->insertValue(!dissected.has_tcp);
        }

        if (need[COL_PAYLOAD_LENGTH])
            col_payload_length->insertValue(static_cast<UInt32>(dissected.payload.size()));
        if (need[COL_PAYLOAD])
        {
            col_payload->insertData(dissected.payload.data(), dissected.payload.size());
            block_bytes += dissected.payload.size();
        }
    }

    approx_bytes_read_for_chunk = bytes_read;

    if (num_rows == 0)
        return {};

    auto make_nullable = [](MutableColumnPtr col, MutableColumnPtr nullmap) -> ColumnPtr
    {
        return ColumnNullable::create(std::move(col), std::move(nullmap));
    };

    /// Every column is moved exactly once here, outside of any loop.
    std::array<ColumnPtr, COL_COUNT> built;
    built[COL_NUMBER] = std::move(col_number);
    built[COL_TIMESTAMP] = std::move(col_timestamp);
    built[COL_CAPTURE_LENGTH] = std::move(col_capture_length);
    built[COL_ORIGINAL_LENGTH] = std::move(col_original_length);
    built[COL_LINK_TYPE] = std::move(col_link_type);
    built[COL_PROTOCOLS] = ColumnArray::create(std::move(col_protocols_data), std::move(col_protocols_offsets));
    built[COL_ETH_SRC] = make_nullable(std::move(col_eth_src), std::move(col_eth_src_null));
    built[COL_ETH_DST] = make_nullable(std::move(col_eth_dst), std::move(col_eth_dst_null));
    built[COL_ETH_TYPE] = std::move(col_eth_type);
    built[COL_VLAN_ID] = make_nullable(std::move(col_vlan_id), std::move(col_vlan_id_null));
    built[COL_IP_VERSION] = make_nullable(std::move(col_ip_version), std::move(col_ip_version_null));
    built[COL_SRC_ADDR] = make_nullable(std::move(col_src_addr), std::move(col_src_addr_null));
    built[COL_DST_ADDR] = make_nullable(std::move(col_dst_addr), std::move(col_dst_addr_null));
    built[COL_IP_PROTOCOL] = std::move(col_ip_protocol);
    built[COL_IP_TTL] = make_nullable(std::move(col_ip_ttl), std::move(col_ip_ttl_null));
    built[COL_SRC_PORT] = make_nullable(std::move(col_src_port), std::move(col_src_port_null));
    built[COL_DST_PORT] = make_nullable(std::move(col_dst_port), std::move(col_dst_port_null));
    built[COL_TCP_FLAGS] = make_nullable(std::move(col_tcp_flags), std::move(col_tcp_flags_null));
    built[COL_TCP_SEQ] = make_nullable(std::move(col_tcp_seq), std::move(col_tcp_seq_null));
    built[COL_TCP_ACK] = make_nullable(std::move(col_tcp_ack), std::move(col_tcp_ack_null));
    built[COL_PAYLOAD_LENGTH] = std::move(col_payload_length);
    built[COL_PAYLOAD] = std::move(col_payload);
    built[COL_RAW] = std::move(col_raw);

    /// The requested header may declare types other than the ones produced above.
    const auto & native_types = getColumnTypes();
    Columns cols;
    cols.reserve(header.columns());
    /// A NULL, such as the port of an ICMP packet, read into a non-Nullable column is the default of the column
    /// with `input_format_null_as_default`, as in the other input formats.
    const RequestedTypeCastSettings cast_settings{
        .null_as_default = format_settings.null_as_default,
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
        .precise_float_parsing = format_settings.precise_float_parsing};
    /// The `DEFAULT` expression of the column replaces such a NULL only with `input_format_defaults_for_omitted_fields`;
    /// otherwise the row keeps the default of the requested type.
    BlockMissingValues * missing_values = format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr;
    for (size_t column_i = 0; column_i < header.columns(); ++column_i)
    {
        const auto & requested = header.getByPosition(column_i);
        size_t idx = getColumnIdx(requested.name);
        ColumnWithTypeAndName column(built[idx], native_types[idx], requested.name);
        castColumnToRequestedType(column, requested.type, cast_settings, column_i, missing_values);
        cols.push_back(std::move(column.column));
    }

    return Chunk(std::move(cols), num_rows);
}

void PCAPBlockInputFormat::resetParser()
{
    reader.reset();
    packet_number = 0;
    block_missing_values.clear();
    approx_bytes_read_for_chunk = 0;

    IInputFormat::resetParser();
}

PCAPSchemaReader::PCAPSchemaReader(ReadBuffer & in_)
    : ISchemaReader(in_)
{
}

NamesAndTypesList PCAPSchemaReader::readSchema()
{
    return getHeaderForPCAP();
}

void registerInputFormatPCAP(FormatFactory & factory);
void registerInputFormatPCAP(FormatFactory & factory)
{
    factory.registerInputFormat(
        "PCAP",
        [](ReadBuffer & buf,
           const Block & sample,
           const RowInputFormatParams & params,
           const FormatSettings & settings) -> InputFormatPtr
        {
            return std::make_shared<PCAPBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), settings, params.max_block_size_rows);
        });
    factory.markFormatSupportsSubsetOfColumns("PCAP");
    /// `registerInputFormat` maps only the `.pcap` extension, derived from the format name.
    factory.registerFileExtension("pcapng", "PCAP");

    factory.setDocumentation("PCAP", Documentation{
        .description = R"DOCS_MD(
| Input | Output  | Alias |
|-------|---------|-------|
| ✔     | ✗       |       |

## Description {#description}

The `PCAP` format reads network packet capture files - both the classic
`pcap` format and the newer `pcapng` format - and produces one row per packet.
Each packet is dissected up to the transport layer (L2-L4), so that Ethernet,
IPv4/IPv6 and TCP/UDP header fields are available as typed columns that can be
queried with SQL.

Both the capture files and the packets are parsed by ClickHouse itself, without
third-party libraries, so the format is available in every build. Only reading
of capture files is supported; live capture is not.

<Note>
The classic `pcap` format is read in both byte orders, with microsecond and
with nanosecond timestamps. In the `pcapng` format, the packets of Enhanced
Packet Blocks, Simple Packet Blocks and the obsolete Packet Blocks are read. A
`pcapng` file can have several sections and several interfaces, each with its
own link type, snapshot length and timestamp resolution, so a capture of
several interfaces at once - for example one produced by `dumpcap -i eth0 -i
lo` - is read as well, and every packet is dissected according to the link
type of its interface. The other blocks, such as name resolution blocks or
interface statistics, are skipped. A Simple Packet Block has no timestamp, so
the `timestamp` of its packet is the Unix epoch.
</Note>

<Note>
The captured bytes are returned as they are stored in the file. A file that
ends in the middle of a record or of a block, a block whose two length fields
differ, and a record that claims more than 128 MiB of captured bytes are
errors.
</Note>

<Note>
Frames are dissected according to the link type of the capture. The supported
link types are Ethernet (`LINKTYPE_ETHERNET`), Linux cooked capture
(`LINKTYPE_LINUX_SLL`), BSD loopback (`LINKTYPE_NULL`), PPI (`LINKTYPE_PPI`),
IEEE 802.11 with or without a radiotap header (`LINKTYPE_IEEE802_11`,
`LINKTYPE_IEEE802_11_RADIOTAP`), and raw IP (`LINKTYPE_RAW`, `LINKTYPE_IPV4`,
`LINKTYPE_IPV6`). For raw IP captures the outermost layer is the IP header, so
`link_type` is `IP` or `IPv6` and the Ethernet columns are empty. Ethernet
captures may hold both Ethernet II frames (`link_type` is `ETHERNET_II`) and
IEEE 802.3 frames, whose type field is a length of at most 1500 (`link_type` is
`IEEE802_3`). An IEEE 802.3 frame carries an `LLC` header, followed by a `SNAP`
header when both SAPs are `0xAA`; the protocol named in the `SNAP` header, for
example IP, is dissected further. Frames of any other link type are not
dissected: they still produce rows with the capture metadata and `raw`, but
`link_type` is `RAW`, `protocols` is `['RAW']`, and the layer-specific columns
are empty.
</Note>

<Note>
A frame can be cut at any byte by the snapshot length of the capture, and it
can hold anything at all. It is dissected up to its last header that is
complete, and nothing in it is an error. When a header up to the IP header,
such as an 802.1Q tag, an 802.11 header or the IP header itself, is cut or is
not valid, the rest of the frame is listed as `RAW`. When a header inside an IP
packet, such as a TCP header, is cut or is not valid, nothing is listed for it:
`protocols` ends with `IP` or `IPv6`, while `ip_protocol` still names it. The
options of the IPv4 and TCP headers and the bodies of the ICMP and ICMPv6
messages are not validated.
</Note>

<Note>
When the radiotap header of an IEEE 802.11 frame has the data padding flag
(`0x20`), the 802.11 header is padded to a multiple of four bytes. The padding
is skipped, and the packet is decoded after it. When the radiotap header has
the flag of a frame check sequence at the end of the frame (`0x10`), its four
bytes are not a part of any layer, and a frame that failed the check (`0x40`)
is not dissected past the radiotap header. When the snapshot length cut the
frame check sequence, only the bytes of it that were captured are removed.
The data of an 802.11 fragment other than the first one is not dissected,
because the fragments are not reassembled.
</Note>

<Note>
A packet can name layers nested one inside another without a limit, for
example a long run of 802.1Q tags, MPLS labels, IP-in-IP headers, IPv6
extension headers, or PPI headers that carry PPI frames. At most 64 layers are
dissected, which is far more than real traffic has; the rest of such a packet
is kept as a `RAW` layer at the end of `protocols`.
</Note>

<Info>
A capture file is a sequence of packet records. Each record stores the
capture timestamp, the number of bytes that were actually saved
(`capture_length`), the packet's true size on the wire (`original_length`),
and the captured bytes themselves. When a capture is taken with a *snapshot
length* smaller than the packets (for example `tcpdump -s 96`), only the first
bytes of each packet are saved, so `capture_length` is smaller than
`original_length`. For a full capture the two are equal.
</Info>

## Layers {#layers}

The `protocols` column lists the layers of a packet by these names:

| Name | Layer |
|------|-------|
| `ETHERNET_II` | Ethernet II header |
| `IEEE802_3` | IEEE 802.3 header, whose type field is the length of the frame data |
| `LLC` | IEEE 802.2 LLC header |
| `SNAP` | LLC header with the `SNAP` extension, which names the carried protocol |
| `STP` | Spanning Tree Protocol BPDU |
| `DOT1Q` | 802.1Q VLAN tag, also a service tag of 802.1ad |
| `MPLS` | MPLS label |
| `SLL` | Linux cooked capture header |
| `LOOPBACK` | BSD loopback header |
| `PPI` | Per-Packet Information header |
| `RADIOTAP` | radiotap header |
| `DOT11_DATA`, `DOT11_QOS_DATA` | IEEE 802.11 data frame header |
| `DOT11_BEACON`, `DOT11_PROBE_REQ`, `DOT11_PROBE_RESP`, `DOT11_ASSOC_REQ`, `DOT11_ASSOC_RESP`, `DOT11_REASSOC_REQ`, `DOT11_REASSOC_RESP`, `DOT11_AUTH`, `DOT11_DEAUTH`, `DOT11_DISASSOC` | IEEE 802.11 management frame |
| `DOT11_ACK`, `DOT11_RTS`, `DOT11_PS_POLL`, `DOT11_CF_END`, `DOT11_END_CF_ACK`, `DOT11_BLOCK_ACK`, `DOT11_BLOCK_ACK_REQ` | IEEE 802.11 control frame |
| `DOT11` | Any other IEEE 802.11 frame |
| `ARP` | ARP packet |
| `PPPOE` | PPPoE header. The PPP frame of a session packet is not dissected |
| `EAPOL` | EAPOL (IEEE 802.1X) packet |
| `IP` | IPv4 header |
| `IPv6` | IPv6 header |
| `HOPOPT`, `IPv6-Route`, `IPv6-Frag`, `AH`, `IPv6-Opts`, `Mobility Header`, `HIP`, `Shim6` | IPv6 extension header |
| `IPSEC_AH`, `IPSEC_ESP` | IPsec Authentication Header and Encapsulating Security Payload header inside an IPv4 packet |
| `TCP`, `UDP` | TCP and UDP headers |
| `ICMP`, `ICMPv6` | ICMP and ICMPv6 messages |
| `RAW` | Bytes that are not dissected: the payload of a TCP or UDP packet, the data of an unknown protocol, a fragment other than the first one, or the rest of a frame after a header that was cut |

## Columns {#columns}

The `PCAP` format produces the following columns:

| Column | Type | Description |
|--------|------|-------------|
| `number` | `UInt64` | 1-based index of the packet within the capture |
| `timestamp` | `DateTime64(9)` | Capture time of the packet, with the precision of the capture file, up to nanoseconds |
| `capture_length` | `UInt32` | Number of bytes saved in the file for this packet; equals `length(raw)` |
| `original_length` | `UInt32` | Size of the packet on the wire; `>= capture_length` |
| `link_type` | `LowCardinality(String)` | Type of the outermost layer, for example `ETHERNET_II`, `IEEE802_3`, or `IP` / `IPv6` for raw IP captures, also when the IP header was cut by the snapshot length |
| `protocols` | `Array(LowCardinality(String))` | Ordered list of the protocol headers dissected from the captured bytes, from the link layer inwards, for example `['ETHERNET_II', 'IP', 'TCP']` (see [Layers](#layers)). IPv6 extension headers are listed right after `IPv6` by their IANA keywords: `HOPOPT`, `IPv6-Route`, `IPv6-Frag`, `AH`, `IPv6-Opts`, `Mobility Header`, `HIP` and `Shim6`. The list stops at the last header that could be decoded: when the transport header was cut off by the snapshot length, even partially, or is not decodable, it ends with `IP` / `IPv6` (or `RAW`) even though `ip_protocol` names the transport. Use `ip_protocol` rather than `has(protocols, 'TCP')` to select packets by transport protocol |
| `eth_src` | `Nullable(String)` | Source MAC address of the outermost Ethernet header, or `NULL` when the link layer is not Ethernet |
| `eth_dst` | `Nullable(String)` | Destination MAC address of the outermost Ethernet header |
| `eth_type` | `LowCardinality(String)` | Protocol carried by the outermost Ethernet frame, for example `IP`; empty when the link layer is not Ethernet. 802.1Q tags are unwrapped, so a VLAN-tagged frame reports the encapsulated protocol and not `DOT1Q`; the tag itself is exposed as `vlan_id`. For an IEEE 802.3 frame it is `LLC`, or the protocol named in the `SNAP` header. When the snapshot length cuts the header of that protocol, or leaves none of it, it is still named from the type field, for example `IP`, while `protocols` ends with `RAW` or with the last complete header |
| `vlan_id` | `Nullable(UInt16)` | 802.1Q VLAN identifier of the tag right after the outermost Ethernet header, if present |
| `ip_version` | `Nullable(UInt8)` | Version of the outermost IP header, `4` or `6`, or `NULL` for non-IP packets. When the snapshot length cuts the IP header, it and the other IP columns are still taken from the captured bytes of the header, and the fields that were not captured are `NULL` (or empty for `ip_protocol`) |
| `src_addr` | `Nullable(IPv6)` | Source address of the outermost IP header; IPv4 addresses are mapped to IPv6 (`::ffff:a.b.c.d`). `NULL` when the snapshot length cut it |
| `dst_addr` | `Nullable(IPv6)` | Destination address of the outermost IP header |
| `ip_protocol` | `LowCardinality(String)` | Protocol carried by the outermost IP packet, taken from the IPv4 `protocol` field or from the IPv6 `next header` field after any extension headers (Hop-by-Hop options, Routing, Fragment and so on), for example `TCP`, `UDP` or `ICMP`. When the snapshot length cuts an IPv6 extension header, or the fixed IPv6 header after its `next header` field, it is the type of that header, for example `IPv6-Route`. It is filled even when the transport header itself was not captured or is not in the packet (a fragment other than the first one), in which case `src_port`, `dst_port` and the TCP columns stay `NULL`. Numbers without a well-known name are rendered in decimal. Empty for non-IP packets |
| `ip_ttl` | `Nullable(UInt16)` | IPv4 TTL or IPv6 hop limit of the outermost IP header |
| `src_port` | `Nullable(UInt16)` | Source port of the TCP or UDP header directly inside the outermost IP header |
| `dst_port` | `Nullable(UInt16)` | Destination port of the TCP or UDP header directly inside the outermost IP header |
| `tcp_flags` | `Nullable(String)` | Comma-separated flags of that TCP header, for example `ACK,PSH` |
| `tcp_seq` | `Nullable(UInt32)` | TCP sequence number |
| `tcp_ack` | `Nullable(UInt32)` | TCP acknowledgement number |
| `payload_length` | `UInt32` | Number of bytes in `payload` |
| `payload` | `String` | Bytes carried by that TCP or UDP header. Empty for other transport protocols, for example `ICMP`, and for non-IP packets |
| `raw` | `String` | The full captured frame, starting at the link layer |

Layer-specific columns are `Nullable`, except `eth_type` and `ip_protocol`.
Those two low-cardinality string columns use an empty string when their layer
is absent. Packets that do not contain a given layer (for example a non-IP
packet, or a UDP packet that has no TCP fields) still produce a row.

The TCP or UDP payload is a contiguous range of the raw frame. It only
covers the bytes within the IP length, and for UDP only the bytes within the
UDP length, so bytes after the datagram, such as the
padding of short Ethernet frames or a link-layer trailer, are part of `raw` but
not of `payload`. When a frame has no such trailing bytes, the payload is a
suffix of `raw`, and
`substring(raw, capture_length - payload_length + 1) = payload`.

## Example usage {#example-usage}

Count packets by transport protocol:

```sql title="Query"
SELECT
    ip_protocol,
    count() AS c
FROM file('capture.pcap', PCAP)
GROUP BY ip_protocol
ORDER BY c DESC
```

```text title="Response"
┌─ip_protocol─┬──────c─┐
│ TCP         │ 268050 │
│ UDP         │ 189389 │
│ ICMP        │  13798 │
└─────────────┴────────┘
```

Find the top TCP destination ports:

```sql title="Query"
SELECT
    dst_port,
    count() AS c
FROM file('capture.pcap', PCAP)
WHERE ip_protocol = 'TCP'
GROUP BY dst_port
ORDER BY c DESC
LIMIT 5
```

Inspect the protocol stack of the first few packets:

```sql title="Query"
SELECT
    number,
    protocols,
    src_addr,
    dst_addr,
    src_port,
    dst_port
FROM file('capture.pcap', PCAP)
LIMIT 3
```

```text title="Response"
┌─number─┬─protocols──────────────────────────┬─src_addr───────────┬─dst_addr───────────┬─src_port─┬─dst_port─┐
│      1 │ ['ETHERNET_II','IP','TCP','RAW']   │ ::ffff:81.95.182.31│ ::ffff:10.0.0.46   │    40890 │    44850 │
│      2 │ ['ETHERNET_II','IP','TCP']         │ ::ffff:10.0.0.46   │ ::ffff:81.95.182.31│    44850 │    40890 │
│      3 │ ['ETHERNET_II','IP','TCP','RAW']   │ ::ffff:10.0.0.46   │ ::ffff:78.47.102.65│    60808 │    51413 │
└────────┴────────────────────────────────────┴────────────────────┴────────────────────┴──────────┴──────────┘
```

## Storing captures in a table {#storing-captures-in-a-table}

The `PCAP` format is read-only, so to keep captures around for repeated
analysis you typically ingest them into a `MergeTree` table. Create a table
whose columns match the ones you care about and `INSERT ... SELECT` from the
capture file:

```sql title="Create table and ingest"
CREATE TABLE packets
(
    timestamp       DateTime64(9),
    src_addr        Nullable(IPv6),
    dst_addr        Nullable(IPv6),
    ip_protocol     LowCardinality(String),
    src_port        Nullable(UInt16),
    dst_port        Nullable(UInt16),
    tcp_flags       Nullable(String),
    capture_length  UInt32,
    payload_length  UInt32,
    raw             String
)
ENGINE = MergeTree
ORDER BY (ip_protocol, timestamp);

INSERT INTO packets
SELECT
    timestamp,
    src_addr,
    dst_addr,
    ip_protocol,
    src_port,
    dst_port,
    tcp_flags,
    capture_length,
    payload_length,
    raw
FROM file('capture.pcap', PCAP);
```

You usually do not need to store both `raw` and `payload`. For frames without
bytes after the TCP or UDP payload, the payload is a suffix of the raw frame, so
it can be recovered from `raw` together with `capture_length` and
`payload_length`:

```sql title="Recover the payload from raw"
SELECT substring(raw, (capture_length - payload_length) + 1) AS payload
FROM packets;
```

This does not hold for padded short Ethernet frames (for example a UDP packet
with a few bytes of payload padded to 60 bytes), frames with a link-layer
trailer, or IP packets with bytes after the UDP datagram (inside the IP length
but outside the UDP length): there `raw` ends with those bytes, and the query
above returns them instead of the payload. Store `payload` as well if your
capture can contain such frames.

Storing only `raw` (plus the two lengths) avoids duplicating the packet bytes,
while still letting you reconstruct the payload on demand. If you never need
the link-layer/header bytes, you can do the opposite and store only `payload`.

The best `ORDER BY` key depends on your queries. Two common choices:

- For flow- or service-oriented analysis (grouping by protocol, port, or
  endpoint), lead with the low-cardinality, frequently-filtered columns, for
  example `ORDER BY (ip_protocol, timestamp)`. This clusters packets of the
  same protocol together and makes such filters and aggregations cheap.
- For time-series analysis (traffic over time, replaying a window of a
  capture), lead with `timestamp`, for example `ORDER BY (timestamp)`, which
  keeps chronologically close packets together and speeds up range scans over
  time.

Put the columns you filter on most often first, and remember that a
low-cardinality prefix (like `ip_protocol`) compresses and skips better than a
high-cardinality one. Note that most layer-specific columns (such as
`dst_port` or `src_addr`) are `Nullable`, and `MergeTree` rejects nullable
columns in the sorting key unless the `allow_nullable_key` setting is enabled;
prefer non-nullable columns like `ip_protocol` and `timestamp` in `ORDER BY`,
or cast/default the nullable ones (for example `assumeNotNull(dst_port)`) if
you need them in the key.

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| `input_format_pcap_max_block_size` | The maximum number of packets (rows) in one block. | `65409` |
| `input_format_pcap_prefer_block_bytes` | A block is finished once the packet bytes it stores reach this amount, even if it has fewer rows than `input_format_pcap_max_block_size`. The count includes the captured bytes of every packet when the `raw` column is read and the payload bytes copied into the `payload` column when it is read, so it bounds the string data of one block for captures with large packets. Reads of other columns only are not limited by bytes. `0` disables the byte limit. | `16744704` |
)DOCS_MD"});
}

void registerPCAPSchemaReader(FormatFactory & factory);
void registerPCAPSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "PCAP",
        [](ReadBuffer & buf, const FormatSettings &)
        {
            return std::make_shared<PCAPSchemaReader>(buf);
        });
}

}
